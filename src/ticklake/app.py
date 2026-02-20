from __future__ import annotations

import logging

from ticklake.config.settings import Settings
from ticklake.core.logging import setup_logging
from ticklake.core.models import SubscriptionSet
from ticklake.pipeline.router import IngestionRouter
from ticklake.pipeline.spool import SpoolWriter
from ticklake.sinks.parquet_writer import ParquetWriter
from ticklake.sinks.timescale_writer import NoopTimescaleWriter, TickWriter, TimescaleWriter
from ticklake.universe.master_loader import build_subscription_set, load_instruments
from ticklake.ws.manager import WebSocketManager, build_connection_plans

logger = logging.getLogger(__name__)


async def run_ingestion(settings: Settings | None = None) -> None:
    cfg = settings or Settings()
    setup_logging(cfg.log_level)

    instruments = load_instruments(cfg.instrument_master_path, cfg.exchange)
    subscriptions = build_subscription_set(instruments, cfg.option_strike_window)
    if cfg.spot_only_mode:
        subscriptions = SubscriptionSet(spot=subscriptions.spot)
        logger.warning("spot-only mode enabled: futures/options subscriptions are disabled")
    plans = build_connection_plans(subscriptions, cfg)
    logger.info(
        "universe loaded spot=%d fut=%d ce=%d pe=%d",
        len(subscriptions.spot),
        len(subscriptions.futures),
        len(subscriptions.options_ce),
        len(subscriptions.options_pe),
    )

    spool = SpoolWriter(cfg.spool_root, cfg.spool_segment_max_bytes, cfg.spool_fsync_every_n)
    timescale: TickWriter
    if cfg.storage_mode.lower() in {"parquet"}:
        logger.warning("running without TimescaleDB (STORAGE_MODE=parquet)")
        timescale = NoopTimescaleWriter()
    else:
        timescale = TimescaleWriter(cfg)
    parquet = ParquetWriter(cfg)
    router = IngestionRouter(
        settings=cfg,
        instruments=[*subscriptions.spot, *subscriptions.futures, *subscriptions.options],
        spool=spool,
        timescale=timescale,
        parquet=parquet,
    )
    manager = WebSocketManager(cfg, plans, router.on_packet)

    await router.start()
    try:
        await manager.start()
    finally:
        await manager.stop()
        await router.stop()
