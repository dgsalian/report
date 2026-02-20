from __future__ import annotations

import asyncio
from datetime import date

import typer
import uvicorn

from ticklake.app import run_ingestion
from ticklake.config.settings import Settings
from ticklake.ops.health import run_health_checks
from ticklake.query.api import create_app
from ticklake.replay.engine import compact_parquet_partition
from ticklake.sinks.timescale_writer import TimescaleWriter

app = typer.Typer(help="Ticklake CLI")


@app.command("run")
def run_cmd() -> None:
    """Run websocket ingestion."""
    asyncio.run(run_ingestion(Settings()))


@app.command("serve-api")
def serve_api(
    host: str | None = typer.Option(default=None, help="API host override."),
    port: int | None = typer.Option(default=None, help="API port override."),
) -> None:
    """Run FastAPI query service."""
    settings = Settings()
    uvicorn.run(
        create_app(settings),
        host=host or settings.api_host,
        port=port or settings.api_port,
        log_level=settings.log_level.lower(),
    )


@app.command("doctor")
def doctor() -> None:
    """Run environment connectivity checks."""
    settings = Settings()
    checks = asyncio.run(run_health_checks(settings))
    failed = False
    for check in checks:
        status = "OK" if check.ok else "FAIL"
        typer.echo(f"{status:4} | {check.name:16} | {check.detail}")
        if not check.ok:
            failed = True
    if failed:
        raise typer.Exit(code=1)


@app.command("backfill-index")
def backfill_index() -> None:
    """Create DB schema/indexes if missing."""
    settings = Settings()

    async def _run() -> None:
        writer = TimescaleWriter(settings)
        await writer.start()
        await writer.close()

    asyncio.run(_run())
    typer.echo("Timescale schema/index ensured.")


@app.command("compact")
def compact(event_date: str = typer.Option(default=date.today().isoformat(), help="YYYY-MM-DD")) -> None:
    """Compact canonical parquet files for a date partition."""
    target = date.fromisoformat(event_date)
    settings = Settings()
    result = compact_parquet_partition(settings.parquet_root_canonical, target, output_prefix="canonical")
    if result is None:
        typer.echo("No files to compact.")
        return
    typer.echo(f"Compacted file: {result}")


if __name__ == "__main__":
    app()
