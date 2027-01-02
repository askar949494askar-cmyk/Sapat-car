import crypto from "crypto";

function hashPayload(body) {
  return crypto
    .createHash("sha256")
    .update(JSON.stringify(body ?? {}))
    .digest("hex");
}

export function registerCarsWriteRoutes(app, pool) {
  app.post("/api/v2/cars", async (req, res) => {
    const idemKey = req.header("Idempotency-Key");
    if (!idemKey) {
      return res.status(400).json({ error: "Idempotency-Key header is required" });
    }

    const endpoint = "POST /api/v2/cars";
    const requestHash = hashPayload(req.body);
    const client = await pool.connect();

    try {
      await client.query("BEGIN");

      const existing = await client.query(
        `SELECT request_hash, response_code, response_body
         FROM idempotency_keys
         WHERE idem_key = $1 AND expires_at > NOW()`,
        [idemKey]
      );

      if (existing.rowCount > 0) {
        const row = existing.rows[0];
        await client.query("COMMIT");
        if (row.request_hash !== requestHash) {
          return res.status(409).json({ error: "Idempotency-Key payload mismatch" });
        }
        return res.status(row.response_code).json(row.response_body);
      }

      const {
        seller_id = null,
        make,
        model,
        year,
        price_usd,
        currency = "USD",
        city_id = 1,
        fuel_type = 1,
        mileage_km = null,
        is_featured = false,
      } = req.body || {};

      if (!make || !model || !year || price_usd === undefined) {
        await client.query("ROLLBACK");
        return res.status(400).json({ error: "make, model, year, price_usd are required" });
      }

      const carRes = await client.query(
        `INSERT INTO cars_v2 (
          seller_id, make, model, year, price_usd, currency,
          city_id, fuel_type, mileage_km, status, is_featured
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,1,$10)
        RETURNING id, created_at, status`,
        [seller_id, make, model, year, price_usd, currency, city_id, fuel_type, mileage_km, is_featured]
      );

      const car = carRes.rows[0];

      await client.query(
        `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
         VALUES ('car', $1, 'car.created', $2::jsonb)`,
        [car.id, JSON.stringify({ car_id: car.id, created_at: car.created_at, make, model, year, price_usd })]
      );

      const responseBody = {
        id: car.id,
        created_at: car.created_at,
        status: car.status,
      };

      await client.query(
        `INSERT INTO idempotency_keys (idem_key, endpoint, request_hash, response_code, response_body)
         VALUES ($1, $2, $3, 201, $4::jsonb)`,
        [idemKey, endpoint, requestHash, JSON.stringify(responseBody)]
      );

      await client.query("COMMIT");
      return res.status(201).json(responseBody);
    } catch (err) {
      await client.query("ROLLBACK");
      console.error("POST /api/v2/cars error:", err);
      return res.status(500).json({ error: "Internal server error" });
    } finally {
      client.release();
    }
  });
}
