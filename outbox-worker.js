import pg from "pg";

const { Pool } = pg;
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});

async function processBatch() {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const { rows } = await client.query(
      `WITH picked AS (
         SELECT id
         FROM outbox_events
         WHERE status = 'pending'
         ORDER BY created_at ASC, id ASC
         FOR UPDATE SKIP LOCKED
         LIMIT 20
       )
       UPDATE outbox_events e
       SET status = 'processing', attempts = e.attempts + 1
       FROM picked
       WHERE e.id = picked.id
       RETURNING e.*`
    );

    if (rows.length === 0) {
      await client.query("COMMIT");
      return 0;
    }

    for (const ev of rows) {
      await client.query(
        `UPDATE outbox_events
         SET status = 'published', published_at = NOW()
         WHERE id = $1`,
        [ev.id]
      );
    }

    await client.query("COMMIT");
    return rows.length;
  } catch (err) {
    await client.query("ROLLBACK");
    console.error("outbox-worker error:", err);
    return 0;
  } finally {
    client.release();
  }
}

async function run() {
  console.log("outbox-worker started");
  while (true) {
    const count = await processBatch();
    await new Promise((r) => setTimeout(r, count > 0 ? 500 : 3000));
  }
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
