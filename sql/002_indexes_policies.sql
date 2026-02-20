CREATE INDEX IF NOT EXISTS idx_ticks_spot_symbol_time ON ticks_spot(symbol, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_fut_symbol_time ON ticks_fut(symbol, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_opt_ce_symbol_time ON ticks_opt_ce(symbol, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_opt_pe_symbol_time ON ticks_opt_pe(symbol, event_ts_recv DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_spot_dedupe ON ticks_spot(dedupe_key, event_ts_recv);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_fut_dedupe ON ticks_fut(dedupe_key, event_ts_recv);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_opt_ce_dedupe ON ticks_opt_ce(dedupe_key, event_ts_recv);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ticks_opt_pe_dedupe ON ticks_opt_pe(dedupe_key, event_ts_recv);

CREATE INDEX IF NOT EXISTS idx_ticks_spot_instrument_time ON ticks_spot(instrument_id, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_fut_instrument_time ON ticks_fut(instrument_id, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_opt_ce_instrument_time ON ticks_opt_ce(instrument_id, event_ts_recv DESC);
CREATE INDEX IF NOT EXISTS idx_ticks_opt_pe_instrument_time ON ticks_opt_pe(instrument_id, event_ts_recv DESC);

ALTER TABLE ticks_spot SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol'
);
ALTER TABLE ticks_fut SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol'
);
ALTER TABLE ticks_opt_ce SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol'
);
ALTER TABLE ticks_opt_pe SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol'
);
