"""
dlt source for PVACD Manual meter manager data — locations and
readings fetched from a REST API service, written to GCS.
"""

import logging
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import dlt
from httpx import Client, Response, Timeout

from aqueduct_dagster.shared.gcp_auth import fetch_secret
from aqueduct_dagster.shared.http import DEFAULT_MAX_RETRIES as _MAX_RETRIES
from aqueduct_dagster.shared.http import TRANSIENT_HTTP_ERRORS as _TRANSIENT_ERRORS
from aqueduct_dagster.shared.http import build_unauthenticated_client, retry_transient
from aqueduct_dagster.shared.pipeline import build_source_pipeline

logger = logging.getLogger(__name__)

_429_BACKOFF = 60.0  # seconds to wait on 429 when Retry-After header is absent
_MAX_RATE_LIMIT_RETRIES = 3


def _fetch_locations(client: Client) -> tuple[list[dict] | None, str | None]:
    """
    Fetch a list of locations from the source
    """
    rate_limit_retries = 0
    result: list[dict[Any, Any]] = []
    while True:

        def _fetch_location_info() -> Response:
            return client.get(url="/aqueduct/wells", params={})

        try:
            resp = retry_transient(
                _fetch_location_info,
                on_retry=lambda exc, attempt, seconds: logger.warning(
                    "Location: error (%s) on attempt %d - retrying in %.0fs", exc, attempt, seconds
                ),
            )
        except _TRANSIENT_ERRORS as err:
            logger.warning(
                "Transient error fetching locations after %d attempts",
                _MAX_RETRIES,
            )
            return None, f"transient network error after {_MAX_RETRIES} attempts: {err}"
        if resp.status_code == 429:
            rate_limit_retries += 1
            if rate_limit_retries > _MAX_RATE_LIMIT_RETRIES:
                return None, f"HTTP 429: rate limited after {_MAX_RATE_LIMIT_RETRIES} retries"
            retry_after = resp.headers.get("Retry-After")
            try:
                delay = float(retry_after) if retry_after else _429_BACKOFF
            except (ValueError, TypeError):
                # Retry-After can be an HTTP-date string ("Thu, 01 Jan ...") — fall back.
                delay = _429_BACKOFF
            logger.warning(
                "Locations: 429 rate limited — waiting %.0fs (attempt %d/%d)",
                delay,
                rate_limit_retries,
                _MAX_RATE_LIMIT_RETRIES,
            )
            time.sleep(delay)
            continue
        if resp.status_code >= 500:
            logger.warning("Location: HTTP %s", resp.status_code)
            return None, f"HTTP {resp.status_code}"
        resp.raise_for_status()
        result = resp.json()
        break
    return result, None


def _fetch_readings_for_location(
    client: Client, loc_id: int, start_time: int, end_time: int | None = None
) -> tuple[list[dict] | None, str | None]:
    """
    Fetch a list of readings for the given location id from the source
    """
    rate_limit_retries = 0
    result: list[dict[Any, Any]] = []
    path = f"aqueduct/wells/{loc_id}/measurements"
    params = {"start_timestamp": start_time}
    if end_time:
        params["end_timestamp"] = end_time
    while True:

        def _fetch_readings() -> Response:
            return client.get(url=path, params=params)

        try:
            resp = retry_transient(
                _fetch_readings,
                on_retry=lambda exc, attempt, seconds: logger.warning(
                    "Location %s: error (%s) on attempt %d - retrying in %.0fs",
                    loc_id,
                    exc,
                    attempt,
                    seconds,
                ),
            )
        except _TRANSIENT_ERRORS as err:
            logger.warning(
                "Location %s: transient error after %d attempts — skipping",
                loc_id,
                _MAX_RETRIES,
            )
            return None, f"transient network error after {_MAX_RETRIES} attempts: {err}"
        if resp.status_code == 404:
            logger.warning("Location %s: 404 — no data endpoint", loc_id)
            return None, None
        if resp.status_code == 429:
            rate_limit_retries += 1
            if rate_limit_retries > _MAX_RATE_LIMIT_RETRIES:
                return None, f"HTTP 429: rate limited after {_MAX_RATE_LIMIT_RETRIES} retries"
            retry_after = resp.headers.get("Retry-After")
            try:
                delay = float(retry_after) if retry_after else _429_BACKOFF
            except (ValueError, TypeError):
                # Retry-After can be an HTTP-date string ("Thu, 01 Jan ...") — fall back.
                delay = _429_BACKOFF
            logger.warning(
                "Location %s: 429 rate limited — waiting %.0fs (attempt %d/%d)",
                loc_id,
                delay,
                rate_limit_retries,
                _MAX_RATE_LIMIT_RETRIES,
            )
            time.sleep(delay)
            continue
        if resp.status_code >= 300:
            logger.warning("Location %s: HTTP %s — skipping", loc_id, resp.status_code)
            return None, f"HTTP {resp.status_code}"
        resp.raise_for_status()
        result = resp.json()
        break
    return result, None


@dlt.source(name="pvacd_manual")
def pvacd_manual_source(
    api_base_url: str = dlt.config.value,
    initial_start_date: str = dlt.config.value,
    gcp_secret: str = dlt.config.value,
    location_ids: list[int] = dlt.config.value,
    _stats: dict | None = None,
) -> Any:
    """dlt source: computes start_ts from initial_start_date and returns the
    pvacd_manual_readings resource (which fetches locations itself)."""
    start_timestamp = int(
        datetime.strptime(initial_start_date, "%Y-%m-%d").replace(tzinfo=UTC).timestamp()
    )
    client = build_unauthenticated_client(
        base_url=api_base_url,
        timeout=Timeout(connect=30.0, read=60.0, write=30.0, pool=30.0),
    )
    client.headers["Authorization"] = f"Bearer {fetch_secret(gcp_secret).strip()}"
    locations, err = _fetch_locations(client)
    if err is not None:
        logger.error("Error fetching locations %s", err)
        client.close()
        raise RuntimeError("PVACD locations fetch failed: %s", err)
    if locations is None:
        logger.error("No locations found")
        client.close()
        return None
    return (
        pvacd_manual_locations(locations=locations),
        pvacd_manual_readings(
            client=client,
            locations=locations,
            start_ts=start_timestamp,
            location_ids=location_ids,
            _stats=_stats,
        ),
    )


@dlt.resource(name="pvacd_manual_locations", write_disposition="replace")
def pvacd_manual_locations(locations: list[dict]) -> Iterator[dict]:
    for location in locations:
        yield {
            "id": location["id"],
            "name": location["name"],
            "description": "Location of well where measurements are made",
            "well_depth": location["total_depth"],
            "latitude": location["latitude"],
            "longitude": location["longitude"],
        }


@dlt.resource(name="pvacd_manual_readings", write_disposition="append", primary_key="reading_id")
def pvacd_manual_readings(
    client: Client,
    locations: list[dict],
    start_ts: int,
    location_ids: list[int],
    _stats: dict | None = None,
) -> Iterator[dict]:
    """Per-location incremental cursor via dlt.current.resource_state() — same
    pattern as hydrovu_readings. Each station has its own cursor; a failed
    station retries from the same point next run rather than being skipped
    permanently.

    First run fetches from start_ts (initial_start_date); later runs fetch
    only what's newer than each station's cursor."""
    cursors: dict[str, int] = dlt.current.resource_state().setdefault("location_cursors", {})
    try:
        fetched = 0
        skipped = 0
        no_data = 0
        errored = 0
        failed_ids: list[int] = []
        rows_yielded = 0
        for location in locations:
            loc_id = location["id"]
            # if location not in list of valid location ids, skip location
            if loc_id not in location_ids:
                skipped += 1
                continue
            loc_start = max(cursors.get(str(loc_id), 0), start_ts)
            logger.info(
                "Fetching readings for location %s (%s) from Unix timestamp %s",
                loc_id,
                location["name"],
                loc_start,
            )
            data, err = _fetch_readings_for_location(client, loc_id, loc_start)
            if err is not None:
                logger.warning(
                    "Location %s (%s) failed: %s — cursor not advanced, will retry next run",
                    loc_id,
                    location["name"],
                    err,
                )
                errored += 1
                failed_ids.append(loc_id)
                continue
            if data is None:
                logger.warning("Location %s (%s): no data (404)", loc_id, location["name"])
                no_data += 1
                continue
            fetched += 1
            max_timestamp = loc_start
            for measurement in data:
                try:
                    timestamp = int(
                        datetime.fromisoformat(measurement["timestamp"])
                        .replace(tzinfo=UTC)
                        .timestamp()
                    )
                except (ValueError, TypeError, KeyError) as err:
                    logger.warning(
                        "Location %s, Measurement %s: %s in parsing timestamp %s — skipping",
                        loc_id,
                        measurement["id"],
                        err,
                        measurement["timestamp"],
                    )
                    errored += 1
                    failed_ids.append(loc_id)
                    continue
                if timestamp > max_timestamp:
                    max_timestamp = timestamp
                rows_yielded += 1
                yield {
                    "reading_id": f"{loc_id}_{measurement['id']}_{timestamp}",
                    "location_id": loc_id,
                    "location_name": location["name"],
                    "well_depth": location["total_depth"],
                    "latitude": location["latitude"],
                    "longitude": location["longitude"],
                    "timestamp": timestamp,
                    "measurement": measurement["value"],
                    "unit": measurement["unit_name_short"],
                }
            cursors[str(loc_id)] = max_timestamp
        logger.info(
            "pvacd manual readings extract complete: %d fetched, %d errored, %d no-data, %d rows yielded",
            fetched,
            errored,
            no_data,
            rows_yielded,
        )
        if _stats is not None:
            _stats["rows_yielded"] = rows_yielded
            _stats["locations_fetched"] = fetched
            _stats["locations_skipped"] = skipped
            _stats["locations_no_data"] = no_data
            _stats["locations_errored"] = errored
            _stats["failed_location_ids"] = failed_ids
    finally:
        client.close()


def build_pipeline() -> dlt.Pipeline:
    return build_source_pipeline("pvacd_manual", "raw_pvacd_manual")


def run_pipeline() -> None:
    pipeline = build_pipeline()
    load_info = pipeline.run(pvacd_manual_source(), loader_file_format="parquet")
    logger.info("Load complete %s", load_info)
