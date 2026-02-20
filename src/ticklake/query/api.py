from __future__ import annotations

import asyncio
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import asyncpg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from ticklake.config.settings import Settings
from ticklake.replay.engine import ReplayEngine

IST_TZ = ZoneInfo("Asia/Kolkata")


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="ticklake-query")
    cfg = settings or Settings()
    app.state.settings = cfg
    app.state.pool = None

    @app.on_event("startup")
    async def _startup() -> None:
        app.state.pool = await asyncpg.create_pool(cfg.timescale_dsn, min_size=1, max_size=8)

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        pool = app.state.pool
        if pool is not None:
            await pool.close()

    @app.get("/health")
    async def health() -> dict[str, Any]:
        pool: asyncpg.Pool = app.state.pool
        async with pool.acquire() as conn:
            alive = await conn.fetchval("SELECT 1")
        return {"ok": alive == 1}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> PlainTextResponse:
        return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/ticks/latest")
    async def ticks_latest(symbol: str = Query(...), instrument: str = Query("SPOT")) -> dict[str, Any]:
        table = _table_from_type(instrument)
        if table is None:
            raise HTTPException(status_code=400, detail="invalid instrument type")
        sql = f"""
            SELECT event_ts_recv, event_ts_exchange, symbol, ltp, bid_px, ask_px, volume, oi
            FROM {table}
            WHERE symbol = $1
            ORDER BY event_ts_recv DESC
            LIMIT 1
        """
        pool: asyncpg.Pool = app.state.pool
        async with pool.acquire() as conn:
            row = await conn.fetchrow(sql, symbol)
        if row is None:
            raise HTTPException(status_code=404, detail="symbol not found")
        return _to_ist_payload(dict(row))

    @app.get("/ohlc")
    async def ohlc(
        symbol: str = Query(...),
        tf: str = Query("1m"),
        instrument: str = Query("SPOT"),
        limit: int = Query(500, ge=1, le=5000),
    ) -> dict[str, Any]:
        table = _table_from_type(instrument)
        interval = _tf_interval(tf)
        if table is None or interval is None:
            raise HTTPException(status_code=400, detail="invalid instrument or timeframe")
        sql = f"""
            SELECT
                time_bucket($2::interval, event_ts_recv) AS bucket,
                first(ltp, event_ts_recv) AS open,
                max(ltp) AS high,
                min(ltp) AS low,
                last(ltp, event_ts_recv) AS close,
                max(volume) AS volume
            FROM {table}
            WHERE symbol = $1
            GROUP BY bucket
            ORDER BY bucket DESC
            LIMIT $3
        """
        pool: asyncpg.Pool = app.state.pool
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql, symbol, interval, limit)
        return {"symbol": symbol, "tf": tf, "rows": [_to_ist_payload(dict(row)) for row in rows]}

    @app.get("/option-chain")
    async def option_chain(underlying: str = Query(...), limit: int = Query(200, ge=1, le=5000)) -> dict[str, Any]:
        pool: asyncpg.Pool = app.state.pool
        sql = """
            WITH ce AS (
                SELECT symbol, event_ts_recv, ltp, oi, volume
                FROM ticks_opt_ce
                WHERE underlying = $1
                ORDER BY event_ts_recv DESC
                LIMIT $2
            ),
            pe AS (
                SELECT symbol, event_ts_recv, ltp, oi, volume
                FROM ticks_opt_pe
                WHERE underlying = $1
                ORDER BY event_ts_recv DESC
                LIMIT $2
            )
            SELECT 'CE' AS side, symbol, event_ts_recv, ltp, oi, volume FROM ce
            UNION ALL
            SELECT 'PE' AS side, symbol, event_ts_recv, ltp, oi, volume FROM pe
            ORDER BY event_ts_recv DESC
        """
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql, underlying, limit)
        return {"underlying": underlying, "rows": [_to_ist_payload(dict(row)) for row in rows]}

    @app.get("/symbol-snapshot")
    async def symbol_snapshot(
        symbol: str = Query(..., min_length=1),
        limit: int = Query(300, ge=1, le=5000),
    ) -> dict[str, Any]:
        key = symbol.strip()
        if not key:
            raise HTTPException(status_code=400, detail="symbol is required")
        derivative_key = key.upper()

        pool: asyncpg.Pool = app.state.pool

        async def _fetch_spot() -> list[dict[str, Any]]:
            async with pool.acquire() as conn:
                return await _latest_rows_for_spot(conn, key, limit)

        async def _fetch_derivatives(table: str) -> list[dict[str, Any]]:
            async with pool.acquire() as conn:
                return await _latest_rows_for_derivatives(conn, table, derivative_key, limit)

        spot, futures, options_ce, options_pe = await asyncio.gather(
            _fetch_spot(),
            _fetch_derivatives("ticks_fut"),
            _fetch_derivatives("ticks_opt_ce"),
            _fetch_derivatives("ticks_opt_pe"),
        )

        return {
            "symbol": key,
            "counts": {
                "spot": len(spot),
                "futures": len(futures),
                "options_ce": len(options_ce),
                "options_pe": len(options_pe),
            },
            "spot": spot,
            "futures": futures,
            "options_ce": options_ce,
            "options_pe": options_pe,
        }

    @app.post("/replay/start")
    async def replay_start(event_date: str = Query(...), limit: int = Query(10000, ge=1, le=100000)) -> dict[str, Any]:
        target_date = date.fromisoformat(event_date)
        engine = ReplayEngine(cfg.parquet_root_raw)
        rows = engine.fetch_raw_packets(target_date, limit=limit)
        return {
            "event_date": event_date,
            "count": len(rows),
            "preview": rows[: min(10, len(rows))],
        }

    @app.get("/dashboard", response_class=HTMLResponse)
    async def dashboard() -> str:
        return """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>Ticklake Dashboard</title>
  <style>
    :root { --bg: #0b1320; --card: #111c2e; --line: #20314a; --ink: #d7e1f3; --muted: #8fa3c6; --accent: #2fbf71; }
    body { margin: 0; font-family: "Segoe UI", sans-serif; background: radial-gradient(circle at 10% 10%, #102645, #0b1320 50%); color: var(--ink); }
    .wrap { max-width: 1180px; margin: 24px auto; padding: 0 16px; }
    .card { border: 1px solid var(--line); background: var(--card); border-radius: 12px; padding: 16px; margin-bottom: 16px; }
    .row { display: flex; gap: 12px; flex-wrap: wrap; align-items: center; }
    input, button { border: 1px solid var(--line); background: #0b1524; color: var(--ink); border-radius: 8px; padding: 8px 10px; }
    button { background: linear-gradient(135deg, #1f8f58, #2fbf71); color: #04150d; font-weight: 600; cursor: pointer; }
    h1, h2 { margin: 0 0 12px; }
    .meta { color: var(--muted); margin-top: 10px; }
    .empty { color: var(--muted); padding: 6px 0; }
    .table-wrap { overflow-x: auto; border: 1px solid var(--line); border-radius: 8px; }
    table { width: 100%; border-collapse: collapse; min-width: 980px; }
    th, td { border-bottom: 1px solid var(--line); padding: 8px; text-align: left; font-size: 13px; white-space: nowrap; }
    th { color: var(--muted); position: sticky; top: 0; background: #0a111d; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <h1>Ticklake Symbol Snapshot</h1>
      <div class="row">
        <input id="symbol" placeholder="Underlying or symbol (e.g. SBIN)" />
        <input id="limit" type="number" min="1" max="5000" value="300" />
        <button onclick="loadSnapshot()">Load Spot + Futures + Options</button>
      </div>
      <div id="meta" class="meta">Enter symbol and load snapshot.</div>
    </div>
    <div class="card">
      <h2>Spot</h2>
      <div id="spot" class="empty">No data loaded.</div>
    </div>
    <div class="card">
      <h2>Futures</h2>
      <div id="futures" class="empty">No data loaded.</div>
    </div>
    <div class="card">
      <h2>Options CE</h2>
      <div id="options-ce" class="empty">No data loaded.</div>
    </div>
    <div class="card">
      <h2>Options PE</h2>
      <div id="options-pe" class="empty">No data loaded.</div>
    </div>
  </div>
  <script>
    const columns = [
      'symbol',
      'underlying',
      'instrument_type',
      'option_type',
      'event_ts_recv',
      'ltp',
      'bid_px',
      'ask_px',
      'volume',
      'oi'
    ];

    function textCell(value) {
      if (value === null || value === undefined) return '';
      return String(value);
    }

    function renderRows(targetId, rows) {
      const target = document.getElementById(targetId);
      if (!rows || rows.length === 0) {
        target.innerHTML = '<div class="empty">No rows found.</div>';
        return;
      }
      const head = columns.map((col) => `<th>${col}</th>`).join('');
      const body = rows.map((row) => {
        const cells = columns.map((col) => `<td>${textCell(row[col])}</td>`).join('');
        return `<tr>${cells}</tr>`;
      }).join('');
      target.innerHTML = `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
    }

    async function loadSnapshot() {
      const symbol = document.getElementById('symbol').value.trim();
      const limit = Number(document.getElementById('limit').value || 300);
      const meta = document.getElementById('meta');
      if (!symbol) {
        meta.textContent = 'Symbol is required.';
        return;
      }

      meta.textContent = 'Loading...';
      const url = `/symbol-snapshot?symbol=${encodeURIComponent(symbol)}&limit=${encodeURIComponent(limit)}`;
      const res = await fetch(url);
      if (!res.ok) {
        meta.textContent = `Error ${res.status}`;
        renderRows('spot', []);
        renderRows('futures', []);
        renderRows('options-ce', []);
        renderRows('options-pe', []);
        return;
      }

      const data = await res.json();
      meta.textContent = `symbol=${data.symbol} | spot=${data.counts.spot} | futures=${data.counts.futures} | ce=${data.counts.options_ce} | pe=${data.counts.options_pe}`;
      renderRows('spot', data.spot);
      renderRows('futures', data.futures);
      renderRows('options-ce', data.options_ce);
      renderRows('options-pe', data.options_pe);
    }

    document.getElementById('symbol').addEventListener('keydown', (event) => {
      if (event.key === 'Enter') {
        loadSnapshot();
      }
    });
  </script>
</body>
</html>
        """

    return app


def _table_from_type(instrument: str) -> str | None:
    mapping = {
        "SPOT": "ticks_spot",
        "FUT": "ticks_fut",
        "CE": "ticks_opt_ce",
        "PE": "ticks_opt_pe",
    }
    return mapping.get(instrument.upper())


def _tf_interval(tf: str) -> str | None:
    mapping = {"1m": "1 minute", "3m": "3 minutes", "5m": "5 minutes", "15m": "15 minutes"}
    return mapping.get(tf.lower())


def _to_ist_payload(payload: dict[str, Any]) -> dict[str, Any]:
    for key in ("event_ts_recv", "event_ts_exchange", "bucket"):
        value = payload.get(key)
        if isinstance(value, datetime):
            if value.tzinfo is None:
                payload[key] = value.replace(tzinfo=ZoneInfo("UTC")).astimezone(IST_TZ)
            else:
                payload[key] = value.astimezone(IST_TZ)
    return payload


async def _latest_rows_for_spot(
    conn: asyncpg.Connection,
    symbol: str,
    limit: int,
) -> list[dict[str, Any]]:
    sql = """
        SELECT
            symbol, underlying, instrument_type, option_type,
            event_ts_recv, event_ts_exchange, ltp, bid_px, ask_px, volume, oi
        FROM (
            SELECT DISTINCT ON (symbol)
                symbol, underlying, instrument_type, option_type,
                event_ts_recv, event_ts_exchange, ltp, bid_px, ask_px, volume, oi
            FROM ticks_spot
            WHERE UPPER(symbol) = UPPER($1) OR UPPER(underlying) = UPPER($1)
            ORDER BY symbol, event_ts_recv DESC
        ) latest
        ORDER BY event_ts_recv DESC
        LIMIT $2
    """
    rows = await conn.fetch(sql, symbol, limit)
    return [_to_ist_payload(dict(row)) for row in rows]


async def _latest_rows_for_derivatives(
    conn: asyncpg.Connection,
    table: str,
    symbol: str,
    limit: int,
) -> list[dict[str, Any]]:
    sql = f"""
        SELECT
            symbol, underlying, instrument_type, option_type,
            event_ts_recv, event_ts_exchange, ltp, bid_px, ask_px, volume, oi
        FROM (
            SELECT DISTINCT ON (symbol)
                symbol, underlying, instrument_type, option_type,
                event_ts_recv, event_ts_exchange, ltp, bid_px, ask_px, volume, oi
            FROM {table}
            WHERE symbol = $1 OR symbol LIKE $1 || '%'
            ORDER BY symbol, event_ts_recv DESC
        ) latest
        ORDER BY event_ts_recv DESC
        LIMIT $2
    """
    rows = await conn.fetch(sql, symbol, limit)
    return [_to_ist_payload(dict(row)) for row in rows]
