// A D1 binding over node:sqlite, for tests that run the real SQL: prepare,
// bind, first, all, run (with meta.changes) and batch (one transaction).
// Schema blocks are read from dinescores_pipeline.py, so a test and the
// pipeline never drift.
import fs from 'node:fs';
import { DatabaseSync } from 'node:sqlite';

const PIPELINE = new URL('../dinescores_pipeline.py', import.meta.url);

/** A """-string constant of the pipeline, e.g. 'D1_SCHEMA_SQL'. */
export function pipelineSql(name) {
  const text = fs.readFileSync(PIPELINE, 'utf8');
  const m = text.match(new RegExp(`^${name} = """\\\\\\n([\\s\\S]*?)"""`, 'm'));
  if (!m) throw new Error(`${name} not found in the pipeline`);
  return m[1];
}

export function d1(sqlite = new DatabaseSync(':memory:')) {
  const statement = (sql, args = []) => ({
    sql,
    args,
    bind: (...a) => statement(sql, a),
    async first(col) {
      const row = sqlite.prepare(sql).get(...args);
      if (row === undefined) return null;
      return col ? row[col] : { ...row };
    },
    async all() {
      return { success: true, results: sqlite.prepare(sql).all(...args).map(r => ({ ...r })) };
    },
    async run() {
      const info = sqlite.prepare(sql).run(...args);
      return { success: true, meta: { changes: Number(info.changes), last_row_id: Number(info.lastInsertRowid) } };
    },
  });
  return {
    sqlite,
    prepare: sql => statement(sql),
    async batch(list) {
      sqlite.exec('BEGIN');
      try {
        const out = [];
        // D1 answers a read in a batch with its rows, a write with its meta
        for (const s of list) out.push(await (/^\s*(?:SELECT|WITH)\b/i.test(s.sql) ? s.all() : s.run()));
        sqlite.exec('COMMIT');
        return out;
      } catch (e) {
        sqlite.exec('ROLLBACK');
        throw e;
      }
    },
    exec: sql => sqlite.exec(sql),
  };
}
