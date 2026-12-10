-- Events waiting to be sent to other systems.
-- Written in the SAME transaction as the order, so they can never be lost.
CREATE TABLE outbox (
    id            BIGSERIAL   PRIMARY KEY,
    event_type    TEXT        NOT NULL,            -- e.g. 'order.placed'
    payload       JSONB       NOT NULL,            -- the event data
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ                      -- NULL = not sent yet
);

-- Lets the relay quickly find events that are not sent yet
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;