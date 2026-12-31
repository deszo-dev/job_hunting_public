// Необязательная изолированная проверка. Никаких внешних подключений.
const assert = require('node:assert/strict')
const { PGlite } = require('@electric-sql/pglite')
const { pg_trgm } = require('@electric-sql/pglite/contrib/pg_trgm')

async function run() {
  const db = new PGlite({ extensions: { pg_trgm } })
  const rows = async sql => (await db.query(sql)).rows
  try {
    await db.exec(`
      CREATE EXTENSION pg_trgm;
      CREATE TEMP TABLE forms (name text COLLATE "C" NOT NULL);
      INSERT INTO forms VALUES ('C'),('C++'),('C#'),('NET'),('.NET'),('Kubernetes');
      CREATE INDEX hints ON forms USING gin (name gin_trgm_ops);
      SET enable_seqscan = off;
      SET pg_trgm.similarity_threshold = 0.3;
    `)
    console.log(await rows(`SELECT current_setting('server_version') AS pg, extversion
                           FROM pg_extension WHERE extname='pg_trgm'`))
    assert.deepEqual(await rows('SELECT count(DISTINCT name)::int AS names FROM forms'),
      [{names:6}])
    const collisions = await rows(`
      SELECT a.name AS x, b.name AS y, similarity(a.name,b.name) AS score
      FROM forms a CROSS JOIN forms b
      WHERE a.name < b.name AND similarity(a.name,b.name) = 1 ORDER BY 1,2`)
    console.log(collisions)
    assert.deepEqual(collisions.map(({x,y}) => [x,y]),
      [['.NET','NET'],['C','C#'],['C','C++'],['C#','C++']])
    const query = "SELECT name FROM forms WHERE name % 'K8s'"
    const plan = await rows('EXPLAIN ' + query)
    assert.match(JSON.stringify(plan), /Bitmap Index Scan on hints/)
    async function check(expected) {
      assert.deepEqual(await rows(query), expected)
      assert.deepEqual(await rows("SELECT name FROM forms WHERE name = 'K8s'"), expected)
    }
    await check([])
    await db.exec("INSERT INTO forms VALUES ('K8s')")
    await check([{name:'K8s'}])
    await db.exec("DELETE FROM forms WHERE name = 'K8s'")
    await check([])
    console.log('GIN + exact: 0 → 1 → 0')
  } finally {
    await db.close()
  }
}
run().catch(error => { console.error(error.message); process.exitCode = 1 })
