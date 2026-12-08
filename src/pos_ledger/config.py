"""Application configuration loaded from environment variables."""

from dataclasses import dataclass
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _validate_timezone(tz_name: str) -> str:
    """Validate that tz_name is a recognized IANA timezone identifier."""
    if not isinstance(tz_name, str) or not tz_name.strip() or tz_name != tz_name.strip():
        raise ValueError(f"Invalid store_timezone: {tz_name!r}")
    try:
        ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
        raise ValueError(f"Invalid store_timezone: {tz_name!r}") from exc
    return tz_name


@dataclass(frozen=True, slots=True)
class LedgerConfig:
    """Pure domain configuration passed into event projection functions."""

    gift_card_max_offline_overspend_minor: int = 2000
    gift_card_per_store_offline_cap_minor: int = 2500
    gift_card_max_concurrent_unleased_stores: int = 5
    loyalty_negative_grace_floor: int = -500
    day_close_hour_local: int = 2
    snapshot_interval_events: int = 100_000
    store_timezone: str = "UTC"

    def __post_init__(self) -> None:
        _validate_timezone(self.store_timezone)


class Settings(BaseSettings):
    """Runtime settings for FastAPI replicas, PostgreSQL pool, and scheduler."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://pos_ledger:pos_ledger_dev@postgres:5432/pos_ledger"
    replica_id: str = "api-1"
    gift_card_max_offline_overspend_minor: int = 2000
    gift_card_per_store_offline_cap_minor: int = 2500
    gift_card_max_concurrent_unleased_stores: int = 5
    loyalty_negative_grace_floor: int = -500
    day_close_hour_local: int = 2
    snapshot_interval_events: int = 100_000
    store_timezone: str = "UTC"
    admin_api_token: str | None = None
    scheduler_target_url: str = "http://nginx:80"
    scheduler_poll_seconds: int = 30

    @field_validator("store_timezone")
    @classmethod
    def validate_store_timezone(cls, value: str) -> str:
        """Reject unrecognized store timezone strings at configuration load."""
        return _validate_timezone(value)

    def to_ledger_config(self) -> LedgerConfig:
        """Return an immutable domain-layer configuration snapshot."""
        return LedgerConfig(
            gift_card_max_offline_overspend_minor=self.gift_card_max_offline_overspend_minor,
            gift_card_per_store_offline_cap_minor=self.gift_card_per_store_offline_cap_minor,
            gift_card_max_concurrent_unleased_stores=self.gift_card_max_concurrent_unleased_stores,
            loyalty_negative_grace_floor=self.loyalty_negative_grace_floor,
            day_close_hour_local=self.day_close_hour_local,
            snapshot_interval_events=self.snapshot_interval_events,
            store_timezone=self.store_timezone,
        )
