from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow.dataset as ds


class ReplayEngine:
    def __init__(self, raw_root: Path) -> None:
        self.raw_root = raw_root

    def fetch_raw_packets(self, event_date: date, limit: int = 10000) -> list[dict]:
        if not self.raw_root.exists():
            return []
        dataset = ds.dataset(str(self.raw_root), format="parquet", partitioning="hive")
        scanner = dataset.scanner(
            filter=ds.field("event_date") == event_date.isoformat(),
            columns=["seq_local", "recv_ts_utc", "connection", "payload_hash", "payload_json"],
        )
        table = scanner.head(limit)
        return table.to_pylist()


def compact_parquet_partition(root: Path, event_date: date, output_prefix: str = "compact") -> Path | None:
    if not root.exists():
        return None
    dataset = ds.dataset(str(root), format="parquet", partitioning="hive")
    scanner = dataset.scanner(filter=ds.field("event_date") == event_date.isoformat())
    table = scanner.to_table()
    if table.num_rows == 0:
        return None
    target = root / f"event_date={event_date.isoformat()}" / f"{output_prefix}-{event_date.isoformat()}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    import pyarrow.parquet as pq

    pq.write_table(table, target, compression="zstd")
    return target
