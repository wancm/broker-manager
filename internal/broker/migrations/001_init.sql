CREATE TABLE
    IF NOT EXISTS accounts (
        user_alias VARCHAR(50) PRIMARY KEY,
        balance DOUBLE PRECISION NOT NULL DEFAULT 0,
        equity DOUBLE PRECISION NOT NULL DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW (),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
    );

CREATE TABLE
    IF NOT EXISTS positions (
        user_alias VARCHAR(50) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        quantity DOUBLE PRECISION NOT NULL DEFAULT 0,
        avg_price DOUBLE PRECISION NOT NULL DEFAULT 0,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW (),
        PRIMARY KEY (user_alias, symbol)
    );

CREATE TABLE
    IF NOT EXISTS orders (
        id BIGSERIAL PRIMARY KEY,
        user_alias VARCHAR(50) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        action VARCHAR(10) NOT NULL,
        order_type VARCHAR(10) NOT NULL,
        quantity DOUBLE PRECISION NOT NULL,
        limit_price DOUBLE PRECISION,
        status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
        filled_qty DOUBLE PRECISION DEFAULT 0,
        avg_fill_price DOUBLE PRECISION,
        commission DOUBLE PRECISION DEFAULT 0,
        reason TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW (),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
    );

CREATE TABLE
    IF NOT EXISTS trades (
        id BIGSERIAL PRIMARY KEY,
        order_id BIGINT NOT NULL REFERENCES orders (id),
        user_alias VARCHAR(50) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        action VARCHAR(10) NOT NULL,
        quantity DOUBLE PRECISION NOT NULL,
        price DOUBLE PRECISION NOT NULL,
        commission DOUBLE PRECISION DEFAULT 0,
        traded_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
    );

CREATE TABLE
    IF NOT EXISTS fee_config (
        user_alias VARCHAR(50) PRIMARY KEY,
        commission_per_lot DOUBLE PRECISION DEFAULT 0,
        commission_pct DOUBLE PRECISION DEFAULT 0,
        spread_points DOUBLE PRECISION DEFAULT 0,
        slippage_points DOUBLE PRECISION DEFAULT 0
    );

CREATE TABLE
    IF NOT EXISTS simulation_config (
        symbol VARCHAR(20) PRIMARY KEY,
        max_volume_per_tick DOUBLE PRECISION DEFAULT 10,
        enable_partial_fill BOOLEAN DEFAULT true
    );

INSERT INTO
    accounts (user_alias, balance, equity)
VALUES
    ('wancm', 100000, 100000) ON CONFLICT DO NOTHING;

INSERT INTO
    fee_config (user_alias)
VALUES
    ('wancm') ON CONFLICT DO NOTHING;

INSERT INTO
    simulation_config (symbol)
VALUES
    ('XAUUSD') ON CONFLICT DO NOTHING;