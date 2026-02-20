from __future__ import annotations

import json
from datetime import datetime, timezone

from ticklake.core.models import RawPacket
from ticklake.pipeline.spool import SpoolWriter


def test_spool_roundtrip(tmp_path) -> None:
    spool = SpoolWriter(root=tmp_path / "spool", segment_max_bytes=1024, fsync_every_n=1)
    spool.start()
    packet1 = RawPacket(
        seq_local=1,
        recv_ts_utc=datetime.now(timezone.utc),
        ws_conn_id="mkt-0",
        payload_json={"k": 1},
        payload_hash="h1",
    )
    packet2 = RawPacket(
        seq_local=2,
        recv_ts_utc=datetime.now(timezone.utc),
        ws_conn_id="opt-0",
        payload_json={"k": 2},
        payload_hash="h2",
    )
    spool.append(packet1)
    spool.append(packet2)
    spool.save_checkpoint(1)
    spool.close()

    spool2 = SpoolWriter(root=tmp_path / "spool", segment_max_bytes=1024, fsync_every_n=1)
    spool2.start()
    assert spool2.load_checkpoint() == 1
    recovered = list(spool2.iter_from(1))
    assert len(recovered) == 1
    assert recovered[0].seq_local == 2


def test_spool_iter_from_skips_invalid_lines(tmp_path) -> None:
    spool_root = tmp_path / "spool"
    segment_dir = spool_root / "segments"
    segment_dir.mkdir(parents=True)
    segment = segment_dir / "segment-00000000.jsonl"

    valid_one = {
        "seq_local": 1,
        "recv_ts_utc": "2026-02-20T05:18:00+00:00",
        "ws_conn_id": "mkt-0",
        "payload_hash": "h1",
        "payload_json": {"k": 1},
    }
    valid_two = {
        "seq_local": 2,
        "recv_ts_utc": "2026-02-20T05:18:01+00:00",
        "ws_conn_id": "opt-0",
        "payload_hash": "h2",
        "payload_json": {"k": 2},
    }
    segment.write_text(
        "\n".join(
            [
                json.dumps(valid_one),
                "",
                "{bad json",
                json.dumps(valid_two),
                "{\"seq_local\": 3",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    spool = SpoolWriter(root=spool_root, segment_max_bytes=1024, fsync_every_n=1)
    recovered = list(spool.iter_from(0))
    assert [packet.seq_local for packet in recovered] == [1, 2]
