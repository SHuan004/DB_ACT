import sql from 'mssql';

export type ColumnMeta = { dataType: string; maxLength?: number | null; precision?: number | null; scale?: number | null; isNullable?: boolean };

export async function getTableColumnMeta(pool: sql.ConnectionPool, table: string, schema?: string): Promise<Record<string, ColumnMeta>> {
  const result = await pool
    .request()
    .input('table', sql.NVarChar, table)
    .input('schema', sql.NVarChar, schema || 'dbo')
    .query(`SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @table AND TABLE_SCHEMA = @schema`);
  const meta: Record<string, ColumnMeta> = {};
  for (const row of result.recordset) {
    meta[row.COLUMN_NAME] = {
      dataType: row.DATA_TYPE,
      maxLength: row.CHARACTER_MAXIMUM_LENGTH,
      precision: row.NUMERIC_PRECISION,
      scale: row.NUMERIC_SCALE,
      isNullable: row.IS_NULLABLE === 'YES',
    } as ColumnMeta;
  }
  return meta;
}

export const qualify = (schema: string, table: string) => `[${schema}].[${table}]`;

export const isBinaryType = (t?: string) => {
  const tt = (t || '').toLowerCase();
  return tt === 'varbinary' || tt === 'binary' || tt === 'image';
};

export function normalizeBinaryValue(tType: string | undefined, value: any) {
  if (!isBinaryType(tType) || value == null || Buffer.isBuffer(value)) return value;
  if (typeof value === 'string') {
    if (/^0x[0-9a-fA-F]+$/.test(value)) return Buffer.from(value.slice(2), 'hex');
    return Buffer.from(value, 'utf8');
  }
  if (typeof value === 'number') return Buffer.from([value]);
  if (typeof value === 'object' && value instanceof Uint8Array) return Buffer.from(value);
  if (value instanceof Date) return value;
  return Buffer.from(String(value), 'utf8');
}

export function mapSqlType(m: ColumnMeta) {
  const t = (m?.dataType || '').toLowerCase();
  switch (t) {
    case 'int':
      return sql.Int;
    case 'bigint':
      return sql.BigInt;
    case 'smallint':
      return sql.SmallInt;
    case 'tinyint':
      return sql.TinyInt;
    case 'bit':
      return sql.Bit;
    case 'decimal':
    case 'numeric':
      return sql.Decimal(m.precision || 18, m.scale || 0);
    case 'float':
      return sql.Float;
    case 'real':
      return sql.Real;
    case 'money':
      return sql.Money;
    case 'smallmoney':
      return sql.SmallMoney;
    case 'date':
      return sql.Date;
    case 'time':
      return sql.Time;
    case 'datetime':
      return sql.DateTime;
    case 'smalldatetime':
      return sql.SmallDateTime;
    case 'datetime2':
      return sql.DateTime2;
    case 'datetimeoffset':
      return sql.DateTimeOffset;
    case 'uniqueidentifier':
      return sql.UniqueIdentifier;
    case 'char':
      return sql.Char(m.maxLength && m.maxLength > 0 ? m.maxLength : 1);
    case 'nchar':
      return sql.NChar(m.maxLength && m.maxLength > 0 ? m.maxLength : 1);
    case 'varchar':
      return sql.VarChar(!m.maxLength || m.maxLength === -1 ? sql.MAX : m.maxLength);
    case 'nvarchar':
      return sql.NVarChar(!m.maxLength || m.maxLength === -1 ? sql.MAX : m.maxLength);
    case 'text':
      return sql.Text;
    case 'ntext':
      return sql.NText;
    case 'xml':
      return sql.Xml;
    case 'binary':
      return sql.VarBinary(m.maxLength && m.maxLength > 0 ? m.maxLength : 8000);
    case 'varbinary':
      return sql.VarBinary(!m.maxLength || m.maxLength === -1 ? sql.MAX : m.maxLength);
    case 'image':
      return sql.Image;
    default:
      return sql.NVarChar(sql.MAX);
  }
}

export async function disableTableChecks(pool: sql.ConnectionPool, qTarget: string, log?: (msg: string) => void) {
  try {
    await pool.request().query(`ALTER TABLE ${qTarget} NOCHECK CONSTRAINT ALL`);
    await pool.request().query(`DISABLE TRIGGER ALL ON ${qTarget}`);
  } catch (e) {
    log?.(`No se pudieron deshabilitar constraints/triggers en ${qTarget}: ${e}`);
  }
}

export async function enableTableChecks(pool: sql.ConnectionPool, qTarget: string) {
  try {
    await pool.request().query(`ALTER TABLE ${qTarget} CHECK CONSTRAINT ALL`);
    await pool.request().query(`ENABLE TRIGGER ALL ON ${qTarget}`);
  } catch {}
}

export async function truncateOrDelete(pool: sql.ConnectionPool, qTarget: string, batchDeleteSize: number, log?: (msg: string) => void) {
  try {
    await pool.request().query(`TRUNCATE TABLE ${qTarget}`);
    log?.(`TRUNCATE ejecutado en ${qTarget.replace(/[\[\]]/g, '')}`);
  } catch {
    let totalDel = 0;
    while (true) {
      const result = await pool.request().query(`DELETE TOP (${batchDeleteSize}) FROM ${qTarget}`);
      const affected = result.rowsAffected && result.rowsAffected[0] ? result.rowsAffected[0] : 0;
      totalDel += affected;
      if (affected === 0) break;
    }
    log?.(`Eliminadas ${totalDel} filas en ${qTarget.replace(/[\[\]]/g, '')} por lotes de ${batchDeleteSize}`);
  }
}

// Defaults para columnas NOT NULL cuando el valor de origen viene null
function parseDefaultsMap(): Record<string, string> {
  const mapStr = process.env.DEFAULTS_MAP || '';
  const out: Record<string, string> = {};
  if (!mapStr) return out;
  for (const pair of mapStr.split(';')) {
    const p = pair.trim();
    if (!p) continue;
    const eq = p.indexOf('=');
    if (eq <= 0) continue;
    const key = p.slice(0, eq).trim(); // Table.Column
    const val = p.slice(eq + 1).trim();
    if (key) out[key] = val;
  }
  return out;
}

function coerceLiteralToType(lit: string, meta: ColumnMeta) {
  const t = (meta?.dataType || '').toLowerCase();
  // Remove optional quotes
  const unq = lit.replace(/^'(.*)'$/, '$1').replace(/^"(.*)"$/, '$1');
  switch (t) {
    case 'int':
    case 'bigint':
    case 'smallint':
    case 'tinyint':
    case 'decimal':
    case 'numeric':
    case 'float':
    case 'real':
    case 'money':
    case 'smallmoney':
      return Number(unq) || 0;
    case 'bit':
      return unq === '1' || /^true$/i.test(unq) ? 1 : 0;
    case 'date':
    case 'datetime':
    case 'smalldatetime':
    case 'datetime2':
    case 'datetimeoffset':
      return new Date(unq || '1900-01-01T00:00:00Z');
    case 'uniqueidentifier':
      return unq || '00000000-0000-0000-0000-000000000000';
    case 'binary':
    case 'varbinary':
    case 'image':
      return Buffer.from([]);
    default:
      return unq; // char/varchar/nchar/nvarchar/text/ntext/xml etc
  }
}

function defaultForType(meta: ColumnMeta) {
  const t = (meta?.dataType || '').toLowerCase();
  switch (t) {
    case 'int':
    case 'bigint':
    case 'smallint':
    case 'tinyint':
    case 'decimal':
    case 'numeric':
    case 'float':
    case 'real':
    case 'money':
    case 'smallmoney':
      return 0;
    case 'bit':
      return 0;
    case 'date':
    case 'datetime':
    case 'smalldatetime':
    case 'datetime2':
    case 'datetimeoffset':
      return new Date('1900-01-01T00:00:00Z');
    case 'uniqueidentifier':
      return '00000000-0000-0000-0000-000000000000';
    case 'binary':
    case 'varbinary':
    case 'image':
      return Buffer.from([]);
    default:
      return '';
  }
}

export function coalesceNonNull(table: string, column: string, meta: ColumnMeta, value: any) {
  if (value != null) return value;
  if (meta?.isNullable !== false) return value; // solo aplicar a NOT NULL
  const fillFlag = process.env.FILL_DEFAULTS_FOR_NON_NULLABLE === 'true' || process.env.RETRY_FILL_EMPTY_STRING_FOR_NON_NULLABLE === 'true';
  if (!fillFlag) return value;
  const map = parseDefaultsMap();
  const key = `${table}.${column}`;
  if (map[key] !== undefined) return coerceLiteralToType(map[key], meta);
  return defaultForType(meta);
}

export function clampToColumn(meta: ColumnMeta, value: any) {
  if (value == null) return value;
  const t = (meta?.dataType || '').toLowerCase();
  const maxLen = meta?.maxLength ?? null;
  if (typeof value === 'string') {
    if ((t.includes('char') || t.includes('text')) && maxLen && maxLen > 0 && maxLen !== -1) {
      return value.length > maxLen ? value.slice(0, maxLen) : value;
    }
  } else if (Buffer.isBuffer(value)) {
    if ((t === 'varbinary' || t === 'binary' || t === 'image') && maxLen && maxLen > 0 && maxLen !== -1) {
      return value.length > maxLen ? value.subarray(0, maxLen) : value;
    }
  }
  return value;
}

export function defaultSqlExpr(column: string, meta: ColumnMeta): string {
  const t = (meta?.dataType || '').toLowerCase();
  const len = meta?.maxLength ?? null;
  const prec = meta?.precision ?? 18;
  const scale = meta?.scale ?? 0;
  const q = (s: string) => s.replace(/'/g, "''");
  switch (t) {
    case 'int':
    case 'smallint':
    case 'tinyint':
    case 'bigint':
      return `CONVERT(${t}, 0) AS [${column}]`;
    case 'decimal':
    case 'numeric':
      return `CONVERT(${t}(${prec},${scale}), 0) AS [${column}]`;
    case 'float':
    case 'real':
      return `CONVERT(${t}, 0) AS [${column}]`;
    case 'money':
    case 'smallmoney':
      return `CONVERT(${t}, 0) AS [${column}]`;
    case 'bit':
      return `CONVERT(bit, 0) AS [${column}]`;
    case 'date':
      return `CONVERT(date, '1900-01-01') AS [${column}]`;
    case 'datetime':
    case 'smalldatetime':
    case 'datetime2':
      return `CONVERT(${t}, '1900-01-01T00:00:00') AS [${column}]`;
    case 'datetimeoffset':
      return `CONVERT(datetimeoffset, '1900-01-01T00:00:00+00:00') AS [${column}]`;
    case 'uniqueidentifier':
      return `CONVERT(uniqueidentifier, '00000000-0000-0000-0000-000000000000') AS [${column}]`;
    case 'binary':
      return `CONVERT(varbinary(${len && len > 0 ? len : 1}), 0x) AS [${column}]`;
    case 'varbinary':
    case 'image':
      return `CONVERT(varbinary(${!len || len === -1 ? 'max' : len}), 0x) AS [${column}]`;
    case 'char':
      return `CONVERT(char(${len && len > 0 ? len : 1}), '') AS [${column}]`;
    case 'nchar':
      return `CONVERT(nchar(${len && len > 0 ? len : 1}), N'') AS [${column}]`;
    case 'varchar':
      return `CONVERT(varchar(${!len || len === -1 ? 'max' : len}), '') AS [${column}]`;
    case 'nvarchar':
      return `CONVERT(nvarchar(${!len || len === -1 ? 'max' : len}), N'') AS [${column}]`;
    case 'text':
      return `CONVERT(varchar(max), '') AS [${column}]`;
    case 'ntext':
      return `CONVERT(nvarchar(max), N'') AS [${column}]`;
    case 'xml':
      return `CONVERT(xml, '') AS [${column}]`;
    default:
      return `CONVERT(nvarchar(4000), N'') AS [${column}]`;
  }
}

// FK helpers: identificar y deshabilitar/habilitar restricciones en tablas que REFERENCIAN a (schema.table)
export async function getReferencingFKs(
  pool: sql.ConnectionPool,
  parentSchema: string,
  parentTable: string
): Promise<Array<{ childSchema: string; childTable: string; fkName: string }>> {
  const q = `
    SELECT
      sch_child.name AS childSchema,
      t_child.name AS childTable,
      fk.name AS fkName
    FROM sys.foreign_keys fk
    INNER JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
    INNER JOIN sys.tables t_parent ON t_parent.object_id = fkc.referenced_object_id
    INNER JOIN sys.schemas sch_parent ON sch_parent.schema_id = t_parent.schema_id
    INNER JOIN sys.tables t_child ON t_child.object_id = fkc.parent_object_id
    INNER JOIN sys.schemas sch_child ON sch_child.schema_id = t_child.schema_id
    WHERE sch_parent.name = @parentSchema AND t_parent.name = @parentTable`;
  const rs = await pool.request().input('parentSchema', sql.NVarChar, parentSchema).input('parentTable', sql.NVarChar, parentTable).query(q);
  return rs.recordset.map((r: any) => ({ childSchema: r.childSchema, childTable: r.childTable, fkName: r.fkName }));
}

export async function disableReferencingFKs(pool: sql.ConnectionPool, parentSchema: string, parentTable: string, log?: (msg: string) => void) {
  const fks = await getReferencingFKs(pool, parentSchema, parentTable);
  if (fks.length === 0) return;
  let sqlBatch = '';
  for (const fk of fks) {
    sqlBatch += `ALTER TABLE [${fk.childSchema}].[${fk.childTable}] NOCHECK CONSTRAINT [${fk.fkName}];\n`;
  }
  await pool.request().batch(sqlBatch);
  log?.(`FKs referenciantes deshabilitadas para ${parentSchema}.${parentTable}: ${fks.length}`);
}

export async function enableReferencingFKs(pool: sql.ConnectionPool, parentSchema: string, parentTable: string, log?: (msg: string) => void) {
  const fks = await getReferencingFKs(pool, parentSchema, parentTable);
  if (fks.length === 0) return;
  let sqlBatch = '';
  for (const fk of fks) {
    sqlBatch += `ALTER TABLE [${fk.childSchema}].[${fk.childTable}] CHECK CONSTRAINT [${fk.fkName}];\n`;
  }
  await pool.request().batch(sqlBatch);
  log?.(`FKs referenciantes habilitadas para ${parentSchema}.${parentTable}: ${fks.length}`);
}

export async function getIdentityColumns(pool: sql.ConnectionPool, schema: string, table: string): Promise<string[]> {
  const res = await pool.request().input('table', sql.NVarChar, table).input('schema', sql.NVarChar, schema).query(`SELECT c.name AS COLUMN_NAME
            FROM sys.columns c
            JOIN sys.tables t ON c.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE t.name = @table AND s.name = @schema AND c.is_identity = 1`);
  return res.recordset.map((r: any) => r.COLUMN_NAME as string);
}

export function buildColumnPlan(
  table: string,
  originMeta: Record<string, ColumnMeta>,
  targetMeta: Record<string, ColumnMeta>,
  commonCols: string[],
  tableShadow: Array<{ source: string; target: string }>
) {
  const binTypes = ['varbinary', 'binary', 'image'];
  const castable: Record<string, string> = {
    'nvarchar->varbinary': 'CONVERT(varbinary(max), [{col}])',
    'varchar->varbinary': 'CONVERT(varbinary(max), [{col}])',
    'int->nvarchar': 'CONVERT(nvarchar(max), [{col}])',
    'int->varchar': 'CONVERT(varchar(max), [{col}])',
    'float->nvarchar': 'CONVERT(nvarchar(max), [{col}])',
    'float->varchar': 'CONVERT(varchar(max), [{col}])',
  };
  const finalCols: string[] = [];
  const selectExprs: string[] = [];
  const transformLog: string[] = [];
  for (const col of commonCols) {
    const oType = originMeta[col]?.dataType;
    const tType = targetMeta[col]?.dataType;
    if (tType === 'timestamp' || tType === 'rowversion') {
      transformLog.push(`Columna ${col}: ${tType} no es insertable, se regenerará en destino`);
      continue;
    }
    if (oType === tType) {
      finalCols.push(col);
      if (binTypes.includes((oType || '').toLowerCase())) {
        selectExprs.push(`CONVERT(varbinary(max), [${col}]) AS [${col}]`);
      } else {
        selectExprs.push(`[${col}]`);
      }
    } else {
      const key = `${oType}->${tType}`;
      if (castable[key]) {
        finalCols.push(col);
        selectExprs.push(castable[key].replace('{col}', col) + ` AS [${col}]`);
        transformLog.push(`Columna ${col}: transformada de ${oType} a ${tType}`);
      } else {
        // Si es NOT NULL en destino, incluir con valor por defecto para no romper el INSERT
        const tInfo = targetMeta[col];
        if (tInfo?.isNullable === false) {
          finalCols.push(col);
          selectExprs.push(defaultSqlExpr(col, tInfo));
          transformLog.push(`Columna ${col}: INCOMPATIBLE (${oType} -> ${tType}), se usará valor por defecto`);
        } else {
          transformLog.push(`Columna ${col}: INCOMPATIBLE (${oType} -> ${tType}), no se migra`);
        }
      }
    }
  }
  for (const m of tableShadow) {
    const srcType = originMeta[m.source]?.dataType;
    const tgtType = targetMeta[m.target]?.dataType;
    if (!tgtType) continue;
    if (tgtType === 'timestamp' || tgtType === 'rowversion') {
      transformLog.push(`Columna sombra ${m.target} ignorada: destino es ${tgtType} (no insertable)`);
      continue;
    }
    if (!finalCols.includes(m.target)) {
      finalCols.push(m.target);
      if ((srcType && srcType.toLowerCase() === 'rowversion') || srcType?.toLowerCase() === 'timestamp') {
        selectExprs.push(`CONVERT(varbinary(8), [${m.source}]) AS [${m.target}]`);
      } else if (srcType && (srcType.toLowerCase() === 'varbinary' || srcType.toLowerCase() === 'binary' || srcType.toLowerCase() === 'image')) {
        selectExprs.push(`CONVERT(varbinary(max), [${m.source}]) AS [${m.target}]`);
      } else if ((tgtType || '').toLowerCase().includes('binary')) {
        selectExprs.push(`CONVERT(varbinary(max), [${m.source}]) AS [${m.target}]`);
      } else {
        selectExprs.push(`[${m.source}] AS [${m.target}]`);
      }
      transformLog.push(`Columna sombra añadida: ${m.source} -> ${m.target}`);
    }
  }
  // Asegurar que TODA columna NOT NULL de destino esté presente; si no se incluyó (por falta en origen o incompatibilidad), usar valor por defecto
  for (const [tCol, tInfo] of Object.entries(targetMeta)) {
    if (tableShadow.some(m => m.target === tCol)) continue;
    const tType = (tInfo?.dataType || '').toLowerCase();
    if (tType === 'timestamp' || tType === 'rowversion') continue;
    if (tInfo?.isNullable === false && !finalCols.includes(tCol)) {
      finalCols.push(tCol);
      selectExprs.push(defaultSqlExpr(tCol, tInfo));
      transformLog.push(`Columna destino ${tCol} NOT NULL no incluida por mapeo: se usará valor genérico por defecto`);
    }
  }
  return { finalCols, selectExprs, transformLog };
}

export async function checkExtraDestinationColumns(
  targetPool: sql.ConnectionPool,
  qTarget: string,
  table: string,
  originCols: string[],
  targetCols: string[],
  tableShadow: Array<{ source: string; target: string }>,
  log?: (msg: string) => void
) {
  const shadowTargets = new Set(tableShadow.map(m => m.target));
  const extraColsTarget = targetCols.filter(col => !originCols.includes(col) && !shadowTargets.has(col));
  if (extraColsTarget.length === 0) return { shouldSkip: false } as const;
  const nonNullExtras: string[] = [];
  for (const exCol of extraColsTarget) {
    try {
      const res = await targetPool.request().query(`SELECT TOP (1) 1 AS HasData FROM ${qTarget} WHERE [${exCol}] IS NOT NULL`);
      if (res.recordset && res.recordset.length > 0) nonNullExtras.push(exCol);
    } catch (e) {
      log?.(`Aviso: no se pudo evaluar columna extra [${exCol}] en ${table}: ${e}`);
    }
  }
  if (nonNullExtras.length > 0) {
    const msg = `Tabla ${table} saltada: columnas extra en destino con datos no nulos -> ${nonNullExtras.join(', ')}`;
    log?.(msg);
    return { shouldSkip: true, message: msg } as const;
  }
  return { shouldSkip: false } as const;
}
