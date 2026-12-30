"""
OTE SOAP - current IM limit (electricity) into Redis, key ote_v7:soap:collateral.

Called by ote_soap.limits after every parsed snapshot. The key is a plain string
(SET, no expiry) holding one JSON object:

    total_czk        im_limit_czk (OTE limitIM)
    free_czk         im_free_resources_czk (OTE freeResourcesIM)
    free_pct         free_czk / total_czk, kept between 0 and 1
    last_updated_ts  snapshot_at as a unix timestamp (when OTE produced the snapshot)

publish_collateral() never raises: a Redis problem is logged and the snapshot still
goes to the database. When there is nothing valid to write the key is left as it is,
so its reader sees the age of the value in last_updated_ts. Without REDIS_HOST
nothing is written (local development).
"""

from __future__ import annotations

import json
import logging
import time

from config import REDIS_DB, REDIS_HOST, REDIS_PASSWORD, REDIS_PORT

KEY = "ote_v7:soap:collateral"
COMMODITY = "E"
ATTEMPTS = 3
BACKOFF_S = 0.5  # doubled after every failed attempt
SOCKET_TIMEOUT_S = 2


def build_payload(rows: list[dict]) -> dict[str, float]:
    """The JSON object for the electricity row of a snapshot; ValueError if it cannot be built."""
    electricity = [r for r in rows if r["commodity"] == COMMODITY]
    if len(electricity) != 1:
        raise ValueError(f"expected one electricity row in the snapshot, found {len(electricity)}")
    row = electricity[0]
    total, free = row["im_limit_czk"], row["im_free_resources_czk"]
    if total is None or free is None:
        raise ValueError(f"IM limit incomplete: im_limit_czk={total}, im_free_resources_czk={free}")
    share = float(free / total) if total > 0 else 0.0
    return {
        "total_czk": float(total),
        "free_czk": float(free),
        "free_pct": round(min(1.0, max(0.0, share)), 6),
        "last_updated_ts": row["snapshot_at"].timestamp(),
    }


def _set(value: str, logger: logging.Logger) -> None:
    """SET the key, retrying with exponential backoff; raises the last Redis error."""
    # Imported here so that an image built before redis was added still runs the snapshot.
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    client = redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, password=REDIS_PASSWORD,
        socket_connect_timeout=SOCKET_TIMEOUT_S, socket_timeout=SOCKET_TIMEOUT_S,
        retry=Retry(NoBackoff(), 0),  # the loop below is the only retry
    )
    try:
        for attempt in range(1, ATTEMPTS + 1):
            try:
                client.set(KEY, value)
                return
            except redis.RedisError as exc:
                if attempt == ATTEMPTS:
                    raise
                logger.warning("Redis SET %s attempt %d of %d failed: %s", KEY, attempt, ATTEMPTS, exc)
                time.sleep(BACKOFF_S * 2 ** (attempt - 1))
    finally:
        client.close()


def publish_collateral(rows: list[dict], logger: logging.Logger, dry_run: bool = False) -> None:
    """Write the IM limit of the parsed snapshot to Redis; dry_run only prints the JSON."""
    try:
        value = json.dumps(build_payload(rows))
        if dry_run:
            print(f"dry run: Redis key {KEY} not written, value: {value}")
            return
        if not REDIS_HOST:
            logger.info("REDIS_HOST is not set, Redis key %s not written", KEY)
            return
        _set(value, logger)
        logger.info("Redis key %s written: %s", KEY, value)
    except Exception as exc:  # the snapshot must reach the database whatever happens here
        logger.error("Redis key %s NOT written: %s: %s", KEY, type(exc).__name__, exc)
