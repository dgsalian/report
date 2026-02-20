from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "ticklake"
    log_level: str = "INFO"
    timezone: str = "Asia/Kolkata"

    dhan_client_id: str = Field(default="", alias="DHAN_CLIENT_ID")
    dhan_access_token: str = Field(default="", alias="DHAN_ACCESS_TOKEN")
    dhan_market_feed_wss: str = Field(default="wss://api-feed.dhan.co", alias="DHAN_MARKET_FEED_WSS")
    dhan_market_feed_version: int = Field(default=2, alias="DHAN_MARKET_FEED_VERSION")
    dhan_market_feed_auth_type: int = Field(default=2, alias="DHAN_MARKET_FEED_AUTH_TYPE")
    ws_request_code: int = Field(default=17, alias="WS_REQUEST_CODE")

    instrument_master_path: Path = Field(
        default=Path("instruments.sample.csv"),
        alias="INSTRUMENT_MASTER_PATH",
    )
    exchange: str = Field(default="NSE", alias="EXCHANGE")
    option_strike_window: int = Field(default=10, alias="OPTION_STRIKE_WINDOW")
    atm_refresh_sec: int = Field(default=60, alias="ATM_REFRESH_SEC")
    spot_only_mode: bool = Field(default=False, alias="SPOT_ONLY_MODE")

    ws_max_connections: int = Field(default=5, alias="WS_MAX_CONNECTIONS")
    ws_mkt_connections: int = Field(default=1, alias="WS_MKT_CONNECTIONS")
    ws_max_instruments_per_connection: int = Field(default=5000, alias="WS_MAX_INSTRUMENTS_PER_CONNECTION")
    ws_queue_maxsize_market: int = Field(default=120_000, alias="WS_QUEUE_MAXSIZE_MARKET")
    ws_queue_maxsize_options: int = Field(default=150_000, alias="WS_QUEUE_MAXSIZE_OPTIONS")
    ws_queue_put_timeout_ms: int = Field(default=20, alias="WS_QUEUE_PUT_TIMEOUT_MS")
    ws_http_429_cooldown_sec: int = Field(default=300, alias="WS_HTTP_429_COOLDOWN_SEC")
    ws_subscribe_batch_delay_ms: int = Field(default=75, alias="WS_SUBSCRIBE_BATCH_DELAY_MS")
    ws_start_stagger_ms: int = Field(default=1500, alias="WS_START_STAGGER_MS")
    ws_reconnect_base_sec: float = 1.0
    ws_reconnect_max_sec: float = 30.0

    data_root: Path = Field(default=Path("data"), alias="DATA_ROOT")
    spool_root: Path = Field(default=Path("data/spool"), alias="SPOOL_ROOT")
    spool_segment_max_bytes: int = Field(default=64 * 1024 * 1024, alias="SPOOL_SEGMENT_MAX_BYTES")
    spool_fsync_every_n: int = Field(default=200, alias="SPOOL_FSYNC_EVERY_N")

    storage_mode: str = Field(default="dual", alias="STORAGE_MODE")
    parquet_compression: str = Field(default="zstd", alias="PARQUET_COMPRESSION")
    parquet_root_raw: Path = Field(default=Path("data_lake/raw"), alias="PARQUET_ROOT_RAW")
    parquet_root_canonical: Path = Field(default=Path("data_lake/canonical"), alias="PARQUET_ROOT_CANONICAL")

    timescale_host: str = Field(default="127.0.0.1", alias="TIMESCALE_HOST")
    timescale_port: int = Field(default=5432, alias="TIMESCALE_PORT")
    timescale_user: str = Field(default="ticklake", alias="TIMESCALE_USER")
    timescale_password: str = Field(default="ticklake", alias="TIMESCALE_PASSWORD")
    timescale_db: str = Field(default="ticklake", alias="TIMESCALE_DB")
    timescale_ssl: str = Field(default="disable", alias="TIMESCALE_SSLMODE")
    timescale_batch_size: int = Field(default=5_000, alias="TIMESCALE_BATCH_SIZE")
    hot_retention_days: int = Field(default=7, alias="HOT_RETENTION_DAYS")
    ingest_worker_count: int = Field(default=2, alias="INGEST_WORKER_COUNT")
    batch_flush_ms: int = Field(default=1000, alias="BATCH_FLUSH_MS")

    api_host: str = Field(default="127.0.0.1", alias="API_HOST")
    api_port: int = Field(default=8080, alias="API_PORT")
    metrics_port: int = Field(default=9108, alias="METRICS_PORT")

    @property
    def timescale_dsn(self) -> str:
        return (
            f"postgresql://{self.timescale_user}:{self.timescale_password}"
            f"@{self.timescale_host}:{self.timescale_port}/{self.timescale_db}"
            f"?sslmode={self.timescale_ssl}"
        )

    @property
    def option_socket_count(self) -> int:
        available = max(self.ws_max_connections - self.ws_mkt_connections, 1)
        return min(4, available)
