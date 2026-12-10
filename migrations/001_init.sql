-- Products that can be sold in a flash sale
CREATE TABLE products (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    price_cents INT         NOT NULL,
    stock       INT         NOT NULL CHECK (stock >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every order placed by a customer
CREATE TABLE orders (
    id          BIGSERIAL PRIMARY KEY,
    product_id  BIGINT      NOT NULL REFERENCES products(id),
    quantity    INT         NOT NULL CHECK (quantity > 0),
    status      TEXT        NOT NULL DEFAULT 'PLACED',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One product for testing: 100 phones in stock
INSERT INTO products (name, price_cents, stock)
VALUES ('Flash Sale Phone', 999900, 100);