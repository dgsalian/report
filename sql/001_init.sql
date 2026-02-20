CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS raw_packets (
    id BIGSERIAL PRIMARY KEY,
    seq_local BIGINT NOT NULL UNIQUE,
    recv_ts_utc TIMESTAMPTZ NOT NULL,
    ws_conn_id TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    payload_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ticks_spot (
    id BIGSERIAL,
    event_ts_exchange TIMESTAMPTZ,
    event_ts_recv TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL,
    symbol TEXT NOT NULL,
    underlying TEXT NOT NULL,
    instrument_type TEXT NOT NULL,
    option_type TEXT,
    ltp NUMERIC(18,6),
    bid_px NUMERIC(18,6),
    ask_px NUMERIC(18,6),
    bid_qty BIGINT,
    ask_qty BIGINT,
    volume BIGINT,
    oi BIGINT,
    raw_packet_seq BIGINT NOT NULL,
    dedupe_key TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ticks_fut (LIKE ticks_spot INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticks_opt_ce (LIKE ticks_spot INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticks_opt_pe (LIKE ticks_spot INCLUDING ALL);

SELECT create_hypertable('ticks_spot', 'event_ts_recv', if_not_exists => TRUE);
SELECT create_hypertable('ticks_fut', 'event_ts_recv', if_not_exists => TRUE);
SELECT create_hypertable('ticks_opt_ce', 'event_ts_recv', if_not_exists => TRUE);
SELECT create_hypertable('ticks_opt_pe', 'event_ts_recv', if_not_exists => TRUE);
