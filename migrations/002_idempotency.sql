-- Each order can carry a unique key from the client.
-- UNIQUE means the database itself refuses a second order with the same key.
ALTER TABLE orders ADD COLUMN idempotency_key TEXT UNIQUE;