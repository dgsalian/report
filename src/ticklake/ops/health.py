from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import asyncpg

from ticklake.config.settings import Settings


@dataclass(slots=True)
class CheckResult:
    name: str
    ok: bool
    detail: str


async def run_health_checks(settings: Settings) -> list[CheckResult]:
    checks: list[CheckResult] = []
    checks.append(_check_token(settings))
    checks.append(_check_master(settings.instrument_master_path))
    if settings.storage_mode.lower() != "parquet":
        checks.append(await _check_timescale(settings))
    else:
        checks.append(CheckResult(name="timescale", ok=True, detail="skipped (STORAGE_MODE=parquet)"))
    return checks


def _check_token(settings: Settings) -> CheckResult:
    ok = bool(settings.dhan_access_token.strip())
    return CheckResult(
        name="dhan_token",
        ok=ok,
        detail="present" if ok else "DHAN_ACCESS_TOKEN is missing",
    )


def _check_master(path: Path) -> CheckResult:
    ok = path.exists()
    return CheckResult(name="instrument_master", ok=ok, detail=str(path))


async def _check_timescale(settings: Settings) -> CheckResult:
    try:
        conn = await asyncpg.connect(settings.timescale_dsn, timeout=5)
        try:
            value = await conn.fetchval("SELECT 1")
            return CheckResult(name="timescale", ok=value == 1, detail="connected")
        finally:
            await conn.close()
    except Exception as exc:
        return CheckResult(name="timescale", ok=False, detail=str(exc))
