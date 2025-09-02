// Imports
import fs from 'fs';
import path from 'path';
import sql from 'mssql';
import dotenv from 'dotenv';
import {
  ColumnMeta,
  getTableColumnMeta,
  qualify,
  isBinaryType,
  normalizeBinaryValue,
  mapSqlType,
  disableTableChecks,
  enableTableChecks,
  truncateOrDelete,
  getIdentityColumns,
  buildColumnPlan,
  checkExtraDestinationColumns,
  disableReferencingFKs,
  enableReferencingFKs,
  coalesceNonNull,
  clampToColumn,
} from './utils';
dotenv.config();

// Tipos y utilidades de metadatos
// Meta utilidades movidas a utils.ts
const EXCLUDE_TABLES = (process.env.EXCLUDE_TABLES || '')
  .split(',')
  .map(t => t.trim())
  .filter(Boolean); // Tablas a excluir
const DRY_RUN = process.env.DRY_RUN === 'true'; // Solo simula, no ejecuta cambios
const BATCH_SIZE = Number(process.env.BATCH_SIZE) || 2000; // Tamaño de lote para inserts (subido por defecto)
const BATCH_DELETE_SIZE = Number(process.env.BATCH_DELETE_SIZE) || 50000; // Borrado por lotes
const SELECT_TIMEOUT_MS = Number(process.env.SELECT_TIMEOUT_MS) || 600000; // 10 min
const INSERT_TIMEOUT_MS = Number(process.env.INSERT_TIMEOUT_MS) || 600000; // 10 min
const DELETE_TIMEOUT_MS = Number(process.env.DELETE_TIMEOUT_MS) || 900000; // 15 min
const USE_NOLOCK = process.env.USE_NOLOCK === 'true'; // reservado, no usado actualmente
const LOG_FILE = process.env.LOG_FILE || path.join(__dirname, 'sync.log');
// Deshabilitar todo al inicio (destino) y reactivar al final. Por defecto: true
const DISABLE_ALL_AT_START = process.env.DISABLE_ALL_AT_START === undefined ? true : process.env.DISABLE_ALL_AT_START === 'true';
// Preservar IDs (IDENTITY) por defecto
const PRESERVE_IDS = process.env.PRESERVE_IDS === undefined ? true : process.env.PRESERVE_IDS === 'true';
// Filtro automático: para tablas cuyo nombre contenga 'Log', traer solo filas del año actual si hay columna fecha conocida
const LOG_TABLES_YEAR_ONLY = process.env.LOG_TABLES_YEAR_ONLY === undefined ? true : process.env.LOG_TABLES_YEAR_ONLY === 'true';
// Mapeo opcional de rowversion/timestamp origen -> columna sombra varbinary en destino
// Formato: Tabla:ColOrigen->ColSombra;OtraTabla:rv->rv_sombra
const ROWVERSION_SHADOW_MAP = process.env.ROWVERSION_SHADOW_MAP || '';
// Mapa opcional de filtros WHERE por tabla (aplicados al SELECT del origen)
// Formato: "Tabla1: YEAR([Fecha]) = YEAR(GETDATE());Tabla2: [FechaRegistro] >= '2025-01-01'"
const SYNC_WHERE_MAP = process.env.SYNC_WHERE_MAP || '';

type ShadowMap = Record<string, Array<{ source: string; target: string }>>;
function parseShadowMap(mapStr: string): ShadowMap {
  const map: ShadowMap = {};
  if (!mapStr) return map;
  for (const part of mapStr.split(';')) {
    const p = part.trim();
    if (!p) continue;
    const [left, right] = p.split('->');
    if (!left || !right) continue;
    const [table, source] = left.split(':');
    if (!table || !source) continue;
    const tbl = table.trim();
    const src = source.trim();
    const tgt = right.trim();
    if (!map[tbl]) map[tbl] = [];
    map[tbl].push({ source: src, target: tgt });
  }
  return map;
}
const SHADOW_MAP = parseShadowMap(ROWVERSION_SHADOW_MAP);

type WhereMap = Record<string, string>;
function parseWhereMap(mapStr: string): WhereMap {
  const map: WhereMap = {};
  if (!mapStr) return map;
  for (const part of mapStr.split(';')) {
    const p = part.trim();
    if (!p) continue;
    const idx = p.indexOf(':');
    if (idx <= 0) continue;
    const table = p.slice(0, idx).trim();
    const where = p.slice(idx + 1).trim();
    if (table && where) map[table] = where;
  }
  return map;
}
const WHERE_MAP = parseWhereMap(SYNC_WHERE_MAP);

function logToFile(msg: string) {
  const line = `[${new Date().toISOString()}] ${msg}\n`;
  fs.appendFileSync(LOG_FILE, line);
}

// Configuración de conexiones
function getConfigFromEnv(prefix: string) {
  const server = process.env[`${prefix}_SERVER`];
  const database = process.env[`${prefix}_DATABASE`];
  const user = process.env[`${prefix}_USER`];
  const password = process.env[`${prefix}_PASSWORD`];
  const port = Number(process.env[`${prefix}_PORT`] || 1433);
  const connectionTimeout = Number(process.env[`${prefix}_CONNECTION_TIMEOUT_MS`] || process.env.DB_CONNECTION_TIMEOUT_MS || 60000);
  const requestTimeout = Number(process.env[`${prefix}_REQUEST_TIMEOUT_MS`] || process.env.DB_REQUEST_TIMEOUT_MS || 600000);
  if (!server || !database || !user || !password) {
    throw new Error(`Faltan variables de entorno para la conexión ${prefix}`);
  }
  // Si es el origen (servidor antiguo), desactivar encrypt
  const isOrigin = prefix === 'DB_ORIGIN';
  return {
    user,
    password,
    server,
    database,
    port,
    connectionTimeout,
    requestTimeout,
    options: isOrigin ? { encrypt: false, trustServerCertificate: true } : { trustServerCertificate: true },
  };
}

const originConfig = getConfigFromEnv('DB_ORIGIN');
const targetConfig = getConfigFromEnv('DB_TARGET');

async function getAllTableNames(pool: sql.ConnectionPool): Promise<string[]> {
  const result = await pool.request().query(`SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'`);
  return result.recordset.map((row: any) => row.TABLE_NAME);
}

async function getTableColumns(pool: sql.ConnectionPool, table: string, schema?: string): Promise<string[]> {
  const result = await pool
    .request()
    .input('table', sql.NVarChar, table)
    .input('schema', sql.NVarChar, schema || 'dbo')
    .query(`SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @table AND TABLE_SCHEMA = @schema`);
  return result.recordset.map((row: any) => row.COLUMN_NAME);
}

async function getTableSchema(pool: sql.ConnectionPool, table: string): Promise<string> {
  const result = await pool
    .request()
    .input('table', sql.NVarChar, table)
    .query(`SELECT TOP 1 TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = @table AND TABLE_TYPE = 'BASE TABLE'`);
  return (result.recordset[0]?.TABLE_SCHEMA as string) || 'dbo';
}

type SyncResult = { status: 'OK' | 'SKIPPED'; rows: number; reason?: string };

async function syncTable(table: string, originPool: sql.ConnectionPool, targetPool: sql.ConnectionPool): Promise<SyncResult> {
  if (EXCLUDE_TABLES.includes(table)) {
    const msg = `Tabla ${table} excluida por configuración.`;
    console.log(msg);
    logToFile(msg);
    return { status: 'SKIPPED', rows: 0, reason: 'Excluida por configuración (EXCLUDE_TABLES)' };
  }
  // Esquema origen/destino y nombres calificados
  const originSchema = await getTableSchema(originPool, table);
  const targetSchema = await getTableSchema(targetPool, table);
  const qOrigin = qualify(originSchema, table);
  const qTarget = qualify(targetSchema, table);
  // Obtener columnas comunes
  const originCols = await getTableColumns(originPool, table, originSchema);
  const targetCols = await getTableColumns(targetPool, table, targetSchema);
  const commonCols = originCols.filter(col => targetCols.includes(col));
  // Columnas sombra configuradas para esta tabla (solo las que existen en origen/destino) y verificación de extras
  const tableShadow = (SHADOW_MAP[table] || []).filter(m => originCols.includes(m.source) && targetCols.includes(m.target));
  const extraCheck = await checkExtraDestinationColumns(targetPool, qTarget, table, originCols, targetCols, tableShadow, logToFile);
  if (extraCheck.shouldSkip) return { status: 'SKIPPED', rows: 0, reason: extraCheck.message || 'Columnas extra con datos no nulos en destino' };
  if (commonCols.length === 0) {
    const msg = `No hay columnas comunes en la tabla ${table}`;
    console.log(msg);
    logToFile(msg);
    return { status: 'OK', rows: 0 };
  }
  // Detectar tipos de columnas y plan de columnas
  const originMeta = await getTableColumnMeta(originPool, table, originSchema);
  const targetMeta = await getTableColumnMeta(targetPool, table, targetSchema);
  const { finalCols, selectExprs, transformLog } = buildColumnPlan(table, originMeta, targetMeta, commonCols, tableShadow);
  if (finalCols.length === 0) {
    const msg = `No hay columnas compatibles para migrar en la tabla ${table}`;
    console.log(msg);
    logToFile(msg);
    transformLog.forEach(logToFile);
    return { status: 'OK', rows: 0 };
  }
  if (transformLog.length > 0) {
    logToFile(`Transformaciones en tabla ${table}:\n` + transformLog.join('\n'));
  }
  const selectCols = selectExprs.join(', ');
  // Filtro WHERE por tabla (explícito o heurístico de LOG por año)
  let whereClause: string | undefined = WHERE_MAP[table];
  if (!whereClause && LOG_TABLES_YEAR_ONLY && /log/i.test(table)) {
    const dateTypeSet = new Set(['datetime', 'smalldatetime', 'date', 'datetime2']);
    const candidateNames = [
      'Fecha',
      'FechaRegistro',
      'FechaHora',
      'FechaCreacion',
      'FechaLog',
      'CreatedAt',
      'CreateDate',
      'created_at',
      'createdAt',
      'Fec',
      'FecEvento',
    ];
    let picked: string | undefined;
    for (const name of candidateNames) {
      const key = Object.keys(originMeta).find(k => k.toLowerCase() === name.toLowerCase());
      if (key && originMeta[key] && dateTypeSet.has((originMeta[key].dataType || '').toLowerCase())) {
        picked = key;
        break;
      }
    }
    if (picked) {
      whereClause = `YEAR([${picked}]) = YEAR(GETDATE())`;
      logToFile(`Filtro automático aplicado a ${table}: solo año actual usando columna [${picked}]`);
    } else {
      logToFile(`Tabla ${table} parece LOG pero no se encontró columna fecha estándar; no se aplicó filtro automático`);
    }
  }
  const colsList = finalCols.map(c => `[${c}]`).join(', ');

  // Deshabilitar constraints y triggers por tabla solo si no se deshabilitó globalmente
  if (!DISABLE_ALL_AT_START) await disableTableChecks(targetPool, qTarget, logToFile);

  // Deshabilitar FKs referenciantes para evitar conflictos en DELETE/TRUNCATE
  try {
    await disableReferencingFKs(targetPool, targetSchema, table, logToFile);
  } catch (e) {
    logToFile(`Aviso: no se pudieron deshabilitar FKs referenciantes de ${targetSchema}.${table}: ${e}`);
  }

  // Borrar datos destino
  if (!DRY_RUN) await truncateOrDelete(targetPool, qTarget, BATCH_DELETE_SIZE, logToFile);

  // IDENTITY en destino
  const identityCols = await getIdentityColumns(targetPool, targetSchema, table);
  const hasIdentity = identityCols.length > 0;
  if (hasIdentity) logToFile(`Tabla ${table}: tiene columna IDENTITY (${identityCols.join(', ')})`);
  else logToFile(`Tabla ${table}: no tiene columna IDENTITY`);

  // Si debemos preservar IDs pero la(s) columna(s) IDENTITY no vienen del origen, saltar tabla
  if (hasIdentity && PRESERVE_IDS) {
    const idInFinal = identityCols.every(c => finalCols.includes(c));
    if (!idInFinal) {
      const msg = `Tabla ${table} saltada: PRESERVE_IDS activo y columna(s) IDENTITY ${identityCols.join(', ')} no presentes en los datos de origen`;
      console.warn(msg);
      logToFile(msg);
      if (!DISABLE_ALL_AT_START) await enableTableChecks(targetPool, qTarget);
      return { status: 'SKIPPED', rows: 0, reason: msg };
    }
  }

  // Inserción con streaming para evitar cargar todo en memoria
  let total = 0;
  const insertBatch = async (batch: any[]) => {
    if (batch.length === 0) return;
    if (DRY_RUN) {
      total += batch.length;
      return;
    }
    const bulkTable = new sql.Table(table);
    (bulkTable as any).schema = targetSchema;
    bulkTable.create = false;
    for (const col of finalCols) {
      const m = targetMeta[col];
      bulkTable.columns.add(col, mapSqlType(m), { nullable: m?.isNullable ?? true });
    }
    for (const row of batch) {
      const values: any[] = [];
      for (const col of finalCols) {
        const tMeta = targetMeta[col];
        let pre = coalesceNonNull(table, col, tMeta, row[col]);
        pre = clampToColumn(tMeta, pre);
        const value = normalizeBinaryValue(tMeta?.dataType, pre);
        values.push(value);
      }
      bulkTable.rows.add(...values);
    }
    await targetPool
      .request()
      .bulk(bulkTable, { keepNulls: true, keepIdentity: hasIdentity, checkConstraints: false, fireTriggers: false, tableLock: true } as any);
    total += batch.length;
    logToFile(`Insertadas ${batch.length} filas en ${table}`);
  };

  await new Promise<void>((resolve, reject) => {
    const request = originPool.request();
    request.stream = true;
    const batch: any[] = [];
    let paused = false;
    const flush = async () => {
      if (batch.length === 0) return;
      try {
        request.pause();
        paused = true;
        const toInsert = batch.splice(0, batch.length);
        await insertBatch(toInsert);
      } catch (e) {
        reject(e);
      } finally {
        request.resume();
        paused = false;
      }
    };

    request.on('row', async (row: any) => {
      batch.push(row);
      if (batch.length >= BATCH_SIZE && !paused) {
        await flush();
      }
    });
    request.on('error', err => reject(err));
    request.on('done', async () => {
      try {
        if (batch.length > 0) {
          await insertBatch(batch.splice(0, batch.length));
        }
        resolve();
      } catch (e) {
        reject(e);
      }
    });
    // Ejecutar el SELECT en streaming
    const query = `SELECT ${selectCols} FROM ${qOrigin}` + (whereClause ? ` WHERE ${whereClause}` : '');
    request.query(query);
  });

  // Rehabilitar FKs referenciantes
  try {
    await enableReferencingFKs(targetPool, targetSchema, table, logToFile);
  } catch (e) {
    logToFile(`Aviso: no se pudieron habilitar FKs referenciantes de ${targetSchema}.${table}: ${e}`);
  }
  // Rehabilitar por tabla solo si no se deshabilitó globalmente
  if (!DISABLE_ALL_AT_START) await enableTableChecks(targetPool, qTarget);
  const msg = `Tabla ${table} sincronizada (${total} filas).`;
  console.log(msg);
  logToFile(msg);
  return { status: 'OK', rows: total };
}

async function main() {
  const originPool = new sql.ConnectionPool(originConfig);
  const targetPool = new sql.ConnectionPool(targetConfig);
  await originPool.connect();
  await targetPool.connect();
  // Deshabilitar triggers y constraints en toda la BD de destino al inicio (opcional)
  if (DISABLE_ALL_AT_START && !DRY_RUN) {
    try {
      logToFile('>>> DESHABILITANDO TODOS LOS TRIGGERS Y CONSTRAINTS EN DESTINO');
      const disableAllSql = `
DECLARE @sql NVARCHAR(MAX) = N'';
SELECT @sql +=
    N'DISABLE TRIGGER ' + QUOTENAME(t.name) +
    N' ON ' + QUOTENAME(s.name) + N'.' + QUOTENAME(o.name) + N';' + CHAR(10)
FROM sys.triggers t
JOIN sys.objects o ON o.object_id = t.parent_id
JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE t.parent_class = 1 AND t.is_ms_shipped = 0;
SELECT @sql +=
    N'ALTER TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) +
    N' NOCHECK CONSTRAINT ALL;' + CHAR(10)
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE t.is_ms_shipped = 0;
EXEC sp_executesql @sql;`;
      await targetPool.request().query(disableAllSql);
      logToFile('>>> TODOS LOS TRIGGERS Y CONSTRAINTS FUERON DESHABILITADOS (DESTINO)');
    } catch (e) {
      logToFile(`No se pudo deshabilitar globalmente en destino: ${e}`);
    }
  }
  let resumen: { tabla: string; filas: number; status: 'OK' | 'SKIPPED' | 'ERROR'; error?: string; reason?: string }[] = [];
  try {
    const tables = await getAllTableNames(originPool);
    for (const table of tables) {
      try {
        const result = await syncTable(table, originPool, targetPool);
        resumen.push({ tabla: table, filas: result.rows, status: result.status, reason: result.reason });
      } catch (err: any) {
        const msg = `Error en tabla ${table}: ${err.message || err}`;
        console.error(msg);
        logToFile(msg);
        resumen.push({ tabla: table, filas: 0, status: 'ERROR', error: err.message || String(err) });
      }
    }
  } finally {
    // Rehabilitar triggers y constraints en toda la BD de destino al final (opcional)
    if (DISABLE_ALL_AT_START && !DRY_RUN) {
      try {
        logToFile('>>> REHABILITANDO TODOS LOS TRIGGERS Y CONSTRAINTS EN DESTINO');
        const enableAllSql = `
DECLARE @sql NVARCHAR(MAX) = N'';
SELECT @sql +=
    N'ALTER TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) +
    N' CHECK CONSTRAINT ALL;' + CHAR(10)
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE t.is_ms_shipped = 0;
SELECT @sql +=
    N'ENABLE TRIGGER ' + QUOTENAME(tr.name) +
    N' ON ' + QUOTENAME(s.name) + N'.' + QUOTENAME(o.name) + N';' + CHAR(10)
FROM sys.triggers tr
JOIN sys.objects o ON o.object_id = tr.parent_id
JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE tr.parent_class = 1 AND tr.is_ms_shipped = 0;
EXEC sp_executesql @sql;`;
        await targetPool.request().query(enableAllSql);
        logToFile('>>> TODOS LOS TRIGGERS Y CONSTRAINTS FUERON REHABILITADOS (DESTINO)');
      } catch (e) {
        logToFile(`No se pudo rehabilitar globalmente en destino: ${e}`);
      }
    }
    await originPool.close();
    await targetPool.close();
    // Resumen final
    const resumenMsg = '\nResumen de sincronización:\n' + resumen.map(r => `${r.tabla}: ${r.status}${r.error ? ' - ' + r.error : ''}`).join('\n');
    console.log(resumenMsg);
    logToFile(resumenMsg);

    // Escribir archivos de salida: OK, ERRORES, SKIPPED
    try {
      const baseDir = path.dirname(LOG_FILE);
      const okPath = path.join(baseDir, 'sync.ok.txt');
      const errPath = path.join(baseDir, 'sync.errors.txt');
      const skippedPath = path.join(baseDir, 'sync.skipped.txt');

      const header = `Generado: ${new Date().toISOString()}\n`;
      const oks = resumen.filter(r => r.status === 'OK');
      const errs = resumen.filter(r => r.status === 'ERROR');
      const skps = resumen.filter(r => r.status === 'SKIPPED');

      const okBody = oks.map(r => `${r.tabla} - ${r.filas} filas`).join('\n');
      const errBody = errs.map(r => `${r.tabla} - Error: ${r.error ?? 'desconocido'}`).join('\n');
      const skpBody = skps.map(r => `${r.tabla} - Motivo: ${r.reason ?? 'no especificado'}`).join('\n');

      fs.writeFileSync(okPath, header + okBody + (okBody ? '\n' : ''));
      fs.writeFileSync(errPath, header + errBody + (errBody ? '\n' : ''));
      fs.writeFileSync(skippedPath, header + skpBody + (skpBody ? '\n' : ''));
      logToFile(`Archivos generados: ${okPath}, ${errPath}, ${skippedPath}`);
    } catch (e) {
      logToFile(`No se pudieron generar archivos OK/ERROR/SKIPPED: ${e}`);
    }
  }
}

main().catch(console.error);
