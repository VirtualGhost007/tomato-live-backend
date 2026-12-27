"""Runtime configuration, all driven by environment variables.

Defaults are chosen so the service runs locally with zero setup
(SQLite + in-process queue). Production knobs (Postgres, Redis GEO,
eval test hooks, webhook secret) are switched on purely via env vars,
which is exactly what the deployment checklist in the README does.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, "") or default)
    except ValueError:
        return default


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, "") or default)
    except ValueError:
        return default


@dataclass
class Settings:
    app_name: str = "Tomato Live"
    # sqlite locally; postgresql+psycopg://... in production
    database_url: str = field(
        default_factory=lambda: os.getenv("DATABASE_URL", "sqlite:///./tomato.db")
    )
    # When set, rider locations are also written to Redis GEO and
    # nearest-rider lookups use GEOSEARCH. Without it we fall back to
    # an indexed bounding-box query + haversine sort in the DB.
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", ""))

    jwt_secret: str = field(
        default_factory=lambda: os.getenv(
            "JWT_SECRET", "dev-only-change-me-use-a-long-random-secret"
        )
    )
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = field(
        default_factory=lambda: _int("JWT_EXPIRE_MINUTES", 60 * 24)
    )

    # The brief asks for this exact secret on the deployment so the
    # automated tests can sign payment webhooks. It is the default so
    # a forgotten env var cannot silently break the test contract;
    # override WEBHOOK_SECRET for any real deployment.
    webhook_secret: str = field(
        default_factory=lambda: os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    )
    webhook_tolerance_seconds: int = field(
        default_factory=lambda: _int("WEBHOOK_TOLERANCE_SECONDS", 300)
    )

    # Test hooks (POST /api/eval/actors) exist only behind this flag.
    eval_mode: bool = field(
        default_factory=lambda: _bool("EVAL_MODE") or _bool("ENABLE_EVAL_ACTORS")
    )
    allow_admin_register: bool = field(
        default_factory=lambda: _bool("ALLOW_ADMIN_REGISTER")
    )

    offer_ttl_seconds: float = field(
        default_factory=lambda: _float("OFFER_TTL_SECONDS", 30)
    )
    rider_offline_seconds: float = field(
        default_factory=lambda: _float("RIDER_OFFLINE_SECONDS", 60)
    )
    dispatch_radius_km: float = field(
        default_factory=lambda: _float("DISPATCH_RADIUS_KM", 10)
    )
    # How long an expired/rejected rider is skipped for the same order
    # before they may be offered it again (only matters if nobody else
    # is available).
    offer_retry_cooldown_seconds: float = field(
        default_factory=lambda: _float("OFFER_RETRY_COOLDOWN_SECONDS", 45)
    )
    default_rider_capacity: int = field(
        default_factory=lambda: _int("DEFAULT_RIDER_CAPACITY", 2)
    )
    avg_rider_speed_kmh: float = field(
        default_factory=lambda: _float("AVG_RIDER_SPEED_KMH", 22)
    )


settings = Settings()
