"""
Unit tests for sources/pvacd_manual/dlt_pipeline.py's fetch helpers and
pvacd_manual_readings resource. No real API calls — httpx.MockTransport
simulates responses.
"""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from httpx import Client, HTTPStatusError, Request, Response

from aqueduct_dagster.sources.pvacd_manual.dlt_pipeline import (
    _fetch_locations,
    _fetch_readings_for_location,
    pvacd_manual_readings,
)
from tests.conftest import client_with_responses_unauthenticated as _client_with_responses_base


def _client_with_responses(responses: list[Response | Exception]) -> tuple[Client, list[Request]]:
    return _client_with_responses_base(responses, base_url="https://api")


# -- _fetch_locations --

LOCATION_RESPONSE = [
    {
        "id": 2603,
        "name": "Harrison Monitor Well #10",
        "total_depth": 800.0,
        "location_name": None,
        "latitude": 33.92219444444444,
        "longitude": -104.80441666666667,
    }
]


class TestFetchLocations:
    def test_returns_list_on_success(self):
        client, _ = _client_with_responses([Response(200, json=LOCATION_RESPONSE)])
        result, err = _fetch_locations(client)
        assert result == LOCATION_RESPONSE

    def test_hits_correct_endpoints(self):
        client, calls = _client_with_responses([Response(200, json=LOCATION_RESPONSE)])
        _fetch_locations(client)
        assert calls[0].url.path == "/aqueduct/wells"

    def test_raises_on_server_error(self):
        client, _ = _client_with_responses([Response(500)])
        data, err = _fetch_locations(client)
        assert data is None
        assert err is not None
        assert "500" in err

    def test_raises_on_unexpected_4xx(self):
        client, _ = _client_with_responses([Response(403)])
        with pytest.raises(HTTPStatusError) as exc_info:
            _fetch_locations(client)
        assert exc_info.value.response.status_code == 403


# -- _fetch_readings_for_location --

READING_RESPONSE = [
    {
        "id": 25391,
        "well_id": 2603,
        "timestamp": "2025-01-31T17:50:24",
        "value": 621.36,
        "observed_property_name": "Depth to water",
        "observed_property_description": "Depth to water below ground surface",
        "observed_property_context": "well",
        "unit_name": "feet",
        "unit_name_short": "ft",
        "unit_description": "feet",
    }
]


class TestFetchReadings:
    def test_returns_list_on_success(self):
        client, _ = _client_with_responses([Response(200, json=READING_RESPONSE)])
        timestamp = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        result, err = _fetch_readings_for_location(client, loc_id=2603, start_time=timestamp)
        assert result == READING_RESPONSE

    def test_hits_correct_endpoint(self):
        client, calls = _client_with_responses([Response(200, json=READING_RESPONSE)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        _fetch_readings_for_location(client, loc_id=2603, start_time=start_time)
        assert calls[0].url.path == "/aqueduct/wells/2603/measurements"
        assert calls[0].url.params["start_timestamp"] == str(start_time)

    def test_endtime_hits_correct_endpoint(self):
        client, calls = _client_with_responses([Response(200, json=READING_RESPONSE)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        end_time = int(
            datetime.fromisoformat("2025-02-01T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        _fetch_readings_for_location(client, loc_id=2603, start_time=start_time, end_time=end_time)
        assert calls[0].url.path == "/aqueduct/wells/2603/measurements"
        assert calls[0].url.params["start_timestamp"] == str(start_time)
        assert calls[0].url.params["end_timestamp"] == str(end_time)

    def test_returns_none_on_404(self):
        client, _ = _client_with_responses([Response(404)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        data, err = _fetch_readings_for_location(client, loc_id=2603, start_time=start_time)
        assert data is None
        assert err is None

    def test_returns_error_reason_on_500(self):
        client, _ = _client_with_responses([Response(500)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        data, err = _fetch_readings_for_location(client, loc_id=2603, start_time=start_time)
        assert data is None
        assert err is not None
        assert "500" in err

    def test_returns_error_reason_on_503(self):
        client, _ = _client_with_responses([Response(503)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        data, err = _fetch_readings_for_location(client, loc_id=2603, start_time=start_time)
        assert data is None
        assert err is not None
        assert "503" in err

    def test_returns_error_on_unexpected_4xx(self):
        client, _ = _client_with_responses([Response(403)])
        start_time = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        data, err = _fetch_readings_for_location(client, loc_id=2603, start_time=start_time)
        assert data is None
        assert err is not None
        assert "403" in err


# -- pvacd_manual_readings --

PVACD_MANUAL_RESULTS = {
    "reading_id": f"{2603}_{25391}_{
        int(datetime.fromisoformat('2025-01-31T17:50:24').replace(tzinfo=UTC).timestamp())
    }",
    "location_id": 2603,
    "location_name": "Harrison Monitor Well #10",
    "well_depth": 800.0,
    "latitude": 33.92219444444444,
    "longitude": -104.80441666666667,
    "timestamp": int(datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()),
    "measurement": 621.36,
    "unit": "ft",
}

DUMMY_CLIENT = MagicMock(spec=Client)


class TestPvacdManualReadings:
    @patch("dlt.current.resource_state", return_value={"location_cursors": {}})
    @patch("aqueduct_dagster.sources.pvacd_manual.dlt_pipeline._fetch_readings_for_location")
    def test_returns_pvacd_manual_readings(self, mock_fetch_readings, mock_state):
        mock_fetch_readings.return_value = (READING_RESPONSE, None)
        start_ts = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        results = list(
            pvacd_manual_readings(
                client=DUMMY_CLIENT,
                locations=LOCATION_RESPONSE,
                start_ts=start_ts,
                location_ids=[2603],
            )
        )
        assert mock_fetch_readings.called
        assert mock_fetch_readings.call_args.args.__contains__(2603)
        assert mock_fetch_readings.call_args.args.__contains__(start_ts)
        assert results[0] == PVACD_MANUAL_RESULTS

    @patch("dlt.current.resource_state", return_value={"location_cursors": {}})
    @patch("aqueduct_dagster.sources.pvacd_manual.dlt_pipeline._fetch_readings_for_location")
    def test_real_error_increments_errored_count(self, mock_fetch_readings, mock_state):
        mock_fetch_readings.return_value = (None, "HTTP 500")
        stats: dict = {}
        start_ts = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        list(
            pvacd_manual_readings(
                client=DUMMY_CLIENT,
                locations=LOCATION_RESPONSE,
                start_ts=start_ts,
                _stats=stats,
                location_ids=[2603],
            )
        )
        assert stats["locations_errored"] == 1

    @patch("dlt.current.resource_state", return_value={"location_cursors": {}})
    @patch("aqueduct_dagster.sources.pvacd_manual.dlt_pipeline._fetch_readings_for_location")
    def test_404_does_not_increments_errored_count(self, mock_fetch_readings, mock_state):
        mock_fetch_readings.return_value = (None, None)
        stats: dict = {}
        start_ts = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        list(
            pvacd_manual_readings(
                client=DUMMY_CLIENT,
                locations=LOCATION_RESPONSE,
                start_ts=start_ts,
                _stats=stats,
                location_ids=[2603],
            )
        )
        assert stats["locations_errored"] == 0
        assert stats["locations_no_data"] == 1
        assert stats["failed_location_ids"] == []

    @patch("dlt.current.resource_state", return_value={"location_cursors": {}})
    @patch("aqueduct_dagster.sources.pvacd_manual.dlt_pipeline._fetch_readings_for_location")
    def test_error_does_not_advance_cursor(self, mock_fetch_readings, mock_state):
        mock_fetch_readings.return_value = (None, "HTTP 500")
        start_ts = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        state: dict = {"location_cursors": {"2603": start_ts}}
        with patch("dlt.current.resource_state", return_value=state):
            list(
                pvacd_manual_readings(
                    client=DUMMY_CLIENT,
                    locations=LOCATION_RESPONSE,
                    start_ts=start_ts,
                    location_ids=[2603],
                )
            )
        assert state["location_cursors"] == {"2603": start_ts}

    @patch("dlt.current.resource_state", return_value={"location_cursors": {}})
    @patch("aqueduct_dagster.sources.pvacd_manual.dlt_pipeline._fetch_readings_for_location")
    def test_partial_failure_stats(self, mock_fetch_readings, mock_state):
        locations = [
            {
                "id": 2603,
                "name": "Harrison Monitor Well #10",
                "total_depth": 800.0,
                "location_name": None,
                "latitude": 33.92219444444444,
                "longitude": -104.80441666666667,
            },
            {
                "id": 2604,
                "name": "Harrison Monitor Well #10",
                "total_depth": 800.0,
                "location_name": None,
                "latitude": 33.92219444444444,
                "longitude": -104.80441666666667,
            },
        ]
        mock_fetch_readings.side_effect = [(READING_RESPONSE, None), (None, "HTTP 500")]
        stats: dict = {}
        start_ts = int(
            datetime.fromisoformat("2025-01-31T17:50:24").replace(tzinfo=UTC).timestamp()
        )
        list(
            pvacd_manual_readings(
                client=DUMMY_CLIENT,
                locations=locations,
                start_ts=start_ts,
                _stats=stats,
                location_ids=[2603, 2604],
            )
        )
        assert stats["locations_fetched"] == 1
        assert stats["locations_errored"] == 1
        assert stats["failed_location_ids"] == [2604]
