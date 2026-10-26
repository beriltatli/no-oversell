CREATE TABLE stock (
    sku          text    PRIMARY KEY,
    initial      integer NOT NULL CHECK (initial >= 0),
    -- The obvious constraint, and it does not stop the naive strategy: a
    -- lost update never drives available negative, it just forgets a sale.
    available    integer NOT NULL CHECK (available >= 0),
    reserved     integer NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    price_cents  bigint  NOT NULL CHECK (price_cents > 0),
    -- Bumped by every change to the row, so an order can record which
    -- version its decrement installed.
    version      bigint  NOT NULL DEFAULT 0
);

CREATE TABLE orders (
    -- One order per idempotency key, enforced by the database rather than
    -- by a check-then-insert in the application (refs/02_bailis_2015_feral_concurrency.pdf §5.2).
    idempotency_key text        PRIMARY KEY,
    sku             text        NOT NULL REFERENCES stock (sku),
    status          text        NOT NULL CHECK (status IN ('pending', 'confirmed', 'compensated')),
    -- Buckets version independently, so a lost-update witness is a
    -- (sku, bucket, stock_version) shared by two orders.
    bucket          integer     NOT NULL DEFAULT 0,
    stock_version   bigint      NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Sharded stock: the units of one SKU split across rows, so concurrent
-- buyers contend on N row locks instead of one.
CREATE TABLE stock_bucket (
    sku        text    NOT NULL REFERENCES stock (sku),
    bucket     integer NOT NULL,
    initial    integer NOT NULL CHECK (initial >= 0),
    available  integer NOT NULL CHECK (available >= 0),
    version    bigint  NOT NULL DEFAULT 0,
    PRIMARY KEY (sku, bucket)
);
