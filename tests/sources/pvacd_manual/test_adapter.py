"""Unit tests for PvacdManualAdapter. No real API or GCS calls."""

from datetime import UTC, datetime

from aqueduct_dagster.sources.pvacd_manual.adapter import PvacdManualAdapter

_record = {
    "location_id": 2603,
    "location_name": "Harrison Monitor Well #10",
    "well_depth": 800.0,
    "latitude": 33.92219444444444,
    "longitude": -104.80441666666667,
    "unit": "ft",
    "readings": {
        f"{2603}_{25391}_{int(datetime.fromisoformat('2025-01-31T17:50:24').replace(tzinfo=UTC).timestamp())}": {
            "timestamp": int(
                datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
            ),
            "value": 621.36,
        }
    },
}


def test_to_thing_produces_correct_key():
    thing = PvacdManualAdapter([_record]).to_thing(_record)
    assert thing.external_key == "pvacd-2603"
    assert thing.location.external_key == "pvacd-2603"
    assert thing.properties["source_specific"]["well_depth"] == {"value": 800, "unit": "ft"}
    assert thing.location.name == "Harrison Monitor Well #10"
    assert thing.location.geometry["coordinates"] == [-104.80441666666667, 33.92219444444444]


def test_to_observations_returns_canonical_obs():
    observations = PvacdManualAdapter([_record]).to_observations(_record)
    assert len(observations) == 1
    assert observations[0].datastream_external_key == "pvacd-2603-dtw"
    assert observations[0].phenomenon_time.timestamp() == int(
        datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
    )
    assert observations[0].phenomenon_time.tzinfo == UTC
    assert observations[0].result == 621.36


def test_build_datastreams_returns_one_stream():
    adapter = PvacdManualAdapter([_record])
    datastream = adapter._build_datastreams(adapter.to_thing(_record))
    assert len(datastream) == 1
    assert datastream[0].external_key == "pvacd-2603-dtw"


def test_fully_successful_batch_has_no_failures():
    records = [_record, {**_record, "location_id": 2603}]
    adapter = PvacdManualAdapter(records)
    list(adapter.run())
    assert adapter.failure_count == 0


def test_bad_record_is_skipped_and_counted_as_failure():
    bad_record = {**_record}
    del bad_record["location_id"]
    adapter = PvacdManualAdapter([bad_record])
    bundles = list(adapter.run())
    assert bundles == []
    assert adapter.failure_count == 1


def test_mixed_batch_good_records_still_produce_bundles():
    bad_record = {**_record}
    del bad_record["location_id"]
    records = [_record, bad_record, {**_record, "location_id": 2603}]
    adapter = PvacdManualAdapter(records)
    bundles = list(adapter.run())
    assert len(bundles) == 2
    assert adapter.failure_count == 1
