"""
Mapping-only adapter for PVACD Manual data — raw records come from GCS (written by
dlt). Fetching and auth live entirely in sources/pvacd_manual/dlt_pipeline.py.
"""

import logging
from collections.abc import Iterator
from datetime import UTC, datetime

from aqueduct_dagster.canonical import (
    DTW_OBS_PROP,
    MANUAL_SENSOR,
    UNIT_FOOT,
    BaseAdapter,
    CanonicalDatastream,
    CanonicalLocation,
    CanonicalObservation,
    CanonicalThing,
    OM_Measurement,
    manual_gwl_datastream_meta,
)

logger = logging.getLogger(__name__)
AGENCY = "PVACD"


class PvacdManualAdapter(BaseAdapter):
    """Receives pre-grouped records (one per location) — pvacd_manual/transform.py
    owns GCS reading, this only maps."""

    def __init__(self, records: list[dict]):
        super().__init__(agency=AGENCY)
        self._records = records
        self._now = datetime.now(UTC)

    def extract(self) -> Iterator[dict]:
        yield from self._records

    def to_thing(self, record: dict) -> CanonicalThing:
        source_id = str(record["location_id"])
        external_key = self.make_location_key(source_id)
        return CanonicalThing(
            external_key=external_key,
            name="Water Well",
            description="Well drilled or set into subsurface for the purposes of pumping water or monitoring "
            + "groundwater",
            location=CanonicalLocation(
                external_key=external_key,
                name=record["location_name"],
                description="Location of well where measurements were collected",
                geometry={
                    "type": "Point",
                    "coordinates": [record["longitude"], record["latitude"]],
                },
                properties={
                    "source_id": source_id,
                    "source_specific": {},
                },
            ),
            properties={
                "agency": self.agency,
                "source_id": source_id,
                "source_specific": {
                    "well_depth": {
                        "value": record["well_depth"],
                        "unit": record["unit"],
                    },
                },
            },
        )

    def to_observations(self, record: dict) -> list[CanonicalObservation]:
        source_id = str(record["location_id"])
        ds_key = self.make_datastream_key(source_id, "dtw")
        observations = []
        for reading in record["readings"]:
            values = record["readings"][reading]
            try:
                timestamp = datetime.fromtimestamp(values["timestamp"], tz=UTC)
            except (ValueError, TypeError, KeyError) as err:
                logger.warning(
                    "Location %s, Reading %s: %s in parsing timestamp %s — skipping",
                    record["location_name"],
                    record["reading_id"],
                    err,
                    values["timestamp"],
                )
                continue
            if timestamp > self._now:
                logger.warning(
                    "Location %s, Reading %s: %s timestamp greater than now — skipping",
                    record["location_name"],
                    record["reading_id"],
                    values["timestamp"],
                )
                continue
            if values["value"] is None:
                logger.warning(
                    "Location %s, Reading %s: measurement value is None — skipping",
                    record["location_name"],
                    record["reading_id"],
                )
                continue
            observations.append(
                CanonicalObservation(
                    phenomenon_time=timestamp,
                    result=values["value"],
                    datastream_external_key=ds_key,
                )
            )
        return observations

    def _build_datastreams(self, thing: CanonicalThing) -> list[CanonicalDatastream]:
        source_id = str(thing.properties["source_id"])
        ds_key = self.make_datastream_key(source_id, "dtw")
        meta = manual_gwl_datastream_meta(self.agency, thing.name)
        return [
            CanonicalDatastream(
                external_key=ds_key,
                name=meta["name"],
                description=meta["description"],
                observation_type=OM_Measurement,
                unit_of_measurement=UNIT_FOOT,
                thing=thing,
                sensor=MANUAL_SENSOR,
                observed_property=DTW_OBS_PROP,
            )
        ]
