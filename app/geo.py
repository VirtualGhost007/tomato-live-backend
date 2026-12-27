"""Geo helpers: haversine distance, ETA, and the optional Redis GEO
location store.

Location writes scale because a ping is a single upsert of the
rider's latest position (plus a GEOADD when Redis is configured) —
we never append a history row per ping to the relational store.
Nearest-rider reads are a GEOSEARCH when Redis is present, otherwise
a bounding-box filter on the indexed (lat, lng) columns followed by
an exact haversine sort of the small candidate set.
"""
from __future__ import annotations

import math

from .config import settings

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def travel_minutes(distance_km: float) -> float:
    speed = max(5.0, settings.avg_rider_speed_kmh)
    return distance_km / speed * 60.0


def bounding_box(lat: float, lng: float, radius_km: float) -> tuple[float, float, float, float]:
    lat_delta = radius_km / 111.32
    lng_delta = radius_km / max(1.0, 111.32 * math.cos(math.radians(lat)))
    return lat - lat_delta, lat + lat_delta, lng - lng_delta, lng + lng_delta


# ---------------------------------------------------------------- Redis GEO
_redis_client = None
_redis_failed = False
GEO_KEY = "tomato:riders:geo"


def _redis():
    global _redis_client, _redis_failed
    if not settings.redis_url or _redis_failed:
        return None
    if _redis_client is None:
        try:
            import redis  # local import: optional dependency path

            _redis_client = redis.Redis.from_url(
                settings.redis_url, socket_connect_timeout=2, socket_timeout=2
            )
            _redis_client.ping()
        except Exception:
            _redis_failed = True
            return None
    return _redis_client


def geo_add(rider_id: str, lat: float, lng: float) -> None:
    client = _redis()
    if client is None:
        return
    try:
        client.geoadd(GEO_KEY, (lng, lat, rider_id))
    except Exception:
        pass  # DB remains the source of truth; GEO is an accelerator


def geo_search_ids(lat: float, lng: float, radius_km: float) -> set[str] | None:
    """Rider ids within radius via Redis GEOSEARCH, or None when Redis
    is unavailable (caller then uses the DB bounding-box path)."""
    client = _redis()
    if client is None:
        return None
    try:
        results = client.geosearch(
            GEO_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
        )
        return {
            r.decode() if isinstance(r, bytes) else str(r) for r in results
        }
    except Exception:
        return None


def geo_rebuild(rows: list[tuple[str, float, float]]) -> None:
    client = _redis()
    if client is None or not rows:
        return
    try:
        pipe = client.pipeline()
        for rider_id, lat, lng in rows:
            pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
        pipe.execute()
    except Exception:
        pass
