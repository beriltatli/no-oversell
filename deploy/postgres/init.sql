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

-- Saga mode. A reservation holds one unit between the decrement and the
-- payment outcome. Reserved stock is counted from these rows rather than
-- kept in a counter on the stock row, which would put a second write on the
-- hot row for every confirmation.
CREATE TABLE reservations (
    idempotency_key text        PRIMARY KEY,
    sku             text        NOT NULL REFERENCES stock (sku),
    bucket          integer     NOT NULL DEFAULT 0,
    stock_version   bigint      NOT NULL,
    -- reserved -> confirmed | released | expired, each transition a
    -- conditional UPDATE from 'reserved', so expiry and a late confirmation
    -- cannot both win.
    status          text        NOT NULL CHECK (status IN ('reserved', 'confirmed', 'released', 'expired')),
    expires_at      timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX reservations_expiry ON reservations (expires_at) WHERE status = 'reserved';

CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    topic        text        NOT NULL,
    key          text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
-- Wakes the relay on commit, so an idle relay does not poll the database
-- that is being measured.
CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('outbox', '');
    RETURN NULL;
END $$;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();

CREATE TABLE processed_messages (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, message_id)
);

-- One database per service: no transaction, foreign key or join can span
-- two services, which is the condition the saga and the outbox exist for.
CREATE DATABASE orders OWNER shop;
CREATE DATABASE payments OWNER shop;

\connect orders

CREATE TABLE orders (
    idempotency_key text        PRIMARY KEY,
    sku             text        NOT NULL,
    -- The price is the inventory's: it arrives with the reservation.
    price_cents     bigint      CHECK (price_cents > 0),
    -- reserving -> reserved -> charging -> paid -> confirmed
    -- reserving -> rejected                      (sold out)
    -- reserved  -> compensated                   (reservation expired before charging)
    -- charging  -> releasing -> compensated      (charge declined)
    -- paid      -> refunding -> compensated      (reservation expired while charging)
    status          text        NOT NULL CHECK (status IN (
                        'reserving', 'reserved', 'charging', 'paid', 'confirmed',
                        'releasing', 'refunding', 'rejected', 'compensated')),
    reason          text,
    -- A payment worker that takes the order holds it until lease_until.
    -- A worker that dies mid-call loses nothing: the lease runs out and the
    -- call is repeated under the same idempotency key.
    lease_until     timestamptz,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX orders_payment_work ON orders (lease_until) WHERE status IN ('reserved', 'charging', 'refunding');

CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    topic        text        NOT NULL,
    key          text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
-- Wakes the relay on commit, so an idle relay does not poll the database
-- that is being measured.
CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('outbox', '');
    RETURN NULL;
END $$;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();

CREATE TABLE processed_messages (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, message_id)
);

\connect payments

-- The provider's own ledger. A charge row is money taken; nothing here is
-- unique per key on purpose, so a provider that ignored idempotency keys
-- would leave the evidence the checker looks for.
CREATE TABLE charges (
    id              bigserial   PRIMARY KEY,
    idempotency_key text        NOT NULL,
    amount_cents    bigint      NOT NULL CHECK (amount_cents > 0),
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX charges_key ON charges (idempotency_key);

CREATE TABLE refunds (
    id              bigserial   PRIMARY KEY,
    idempotency_key text        NOT NULL,
    amount_cents    bigint      NOT NULL CHECK (amount_cents > 0),
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX refunds_key ON refunds (idempotency_key);

-- Requests the provider has answered, by key and operation, with the
-- answer: a retry gets the same answer instead of a second charge.
CREATE TABLE idempotency (
    idempotency_key text        NOT NULL,
    operation       text        NOT NULL CHECK (operation IN ('charge', 'refund')),
    outcome         text        NOT NULL CHECK (outcome IN ('succeeded', 'declined')),
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (idempotency_key, operation)
);
