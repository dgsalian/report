from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

RAW_PACKETS_TOTAL = Counter("ticklake_raw_packets_total", "Total raw websocket packets received")
CANONICAL_TICKS_TOTAL = Counter("ticklake_canonical_ticks_total", "Total parsed canonical ticks")
WS_RECONNECTS_TOTAL = Counter("ticklake_ws_reconnects_total", "Total websocket reconnects", ["connection"])
PIPELINE_ERRORS_TOTAL = Counter("ticklake_pipeline_errors_total", "Pipeline errors", ["stage"])

QUEUE_DEPTH = Gauge("ticklake_queue_depth", "In-memory queue depth", ["queue"])
SPOOL_LAG = Gauge("ticklake_spool_lag_packets", "Difference between received and flushed packets")
DB_WRITE_LATENCY_SEC = Histogram(
    "ticklake_db_write_latency_seconds",
    "Timescale write latency",
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
