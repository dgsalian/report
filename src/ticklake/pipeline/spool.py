from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from ticklake.core.models import RawPacket

logger = logging.getLogger(__name__)


class SpoolWriter:
    def __init__(self, root: Path, segment_max_bytes: int, fsync_every_n: int = 200) -> None:
        self.root = root
        self.segment_max_bytes = segment_max_bytes
        self.fsync_every_n = max(fsync_every_n, 1)
        self.segment_dir = self.root / "segments"
        self.checkpoint_file = self.root / "checkpoint.txt"
        self._fh = None
        self._segment_idx = -1
        self._segment_bytes = 0
        self._since_fsync = 0

    def start(self) -> None:
        self.segment_dir.mkdir(parents=True, exist_ok=True)
        self._segment_idx = self._discover_last_segment()
        self._open_next_segment_if_needed(force=False)

    def close(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
            self._fh = None

    def load_checkpoint(self) -> int:
        if not self.checkpoint_file.exists():
            return 0
        text = self.checkpoint_file.read_text(encoding="utf-8").strip()
        return int(text) if text else 0

    def save_checkpoint(self, seq: int) -> None:
        self.checkpoint_file.write_text(str(seq), encoding="utf-8")

    def append(self, packet: RawPacket) -> None:
        self._open_next_segment_if_needed(force=False)
        payload = {
            "seq_local": packet.seq_local,
            "recv_ts_utc": packet.recv_ts_utc.isoformat(),
            "ws_conn_id": packet.ws_conn_id,
            "payload_hash": packet.payload_hash,
            "payload_json": packet.payload_json,
        }
        line = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8") + b"\n"
        assert self._fh is not None
        self._fh.write(line.decode("utf-8"))
        self._segment_bytes += len(line)
        self._since_fsync += 1
        if self._since_fsync >= self.fsync_every_n:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._since_fsync = 0
        if self._segment_bytes >= self.segment_max_bytes:
            self._open_next_segment_if_needed(force=True)

    def iter_from(self, seq_exclusive: int) -> Iterator[RawPacket]:
        for path in sorted(self.segment_dir.glob("segment-*.jsonl")):
            with path.open("r", encoding="utf-8") as fh:
                for line_no, line in enumerate(fh, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        payload = json.loads(line)
                        seq = int(payload["seq_local"])
                        if seq <= seq_exclusive:
                            continue
                        recv_ts = _parse_dt(str(payload["recv_ts_utc"]))
                        yield RawPacket(
                            seq_local=seq,
                            recv_ts_utc=recv_ts,
                            ws_conn_id=str(payload["ws_conn_id"]),
                            payload_json=payload["payload_json"],
                            payload_hash=str(payload["payload_hash"]),
                        )
                    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                        logger.warning(
                            "skipping invalid spool line file=%s line=%d error=%s",
                            path.name,
                            line_no,
                            exc,
                        )
                        continue

    def _discover_last_segment(self) -> int:
        max_idx = -1
        for path in self.segment_dir.glob("segment-*.jsonl"):
            stem = path.stem
            try:
                max_idx = max(max_idx, int(stem.split("-")[1]))
            except (IndexError, ValueError):
                continue
        return max_idx

    def _open_next_segment_if_needed(self, force: bool) -> None:
        if self._fh is not None and not force and self._segment_bytes < self.segment_max_bytes:
            return
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
            self._fh = None
            self._segment_bytes = 0
            self._since_fsync = 0

        self._segment_idx += 1
        path = self.segment_dir / f"segment-{self._segment_idx:08d}.jsonl"
        self._fh = path.open("a", encoding="utf-8")
        self._segment_bytes = path.stat().st_size if path.exists() else 0


def _parse_dt(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
