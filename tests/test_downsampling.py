from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import urllib.error
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest
from conftest import load_module

downsampling = load_module(
    "medium_to_long_backfill_test",
    "jobs/downsampling/medium_to_long_backfill.py",
)
raw_downsampling = load_module(
    "raw_to_medium_test",
    "jobs/downsampling/raw_to_medium.py",
)
raw_archive = load_module(
    "raw_archive_cleanup_test",
    "jobs/downsampling/raw_archive_cleanup.py",
)


def _raw_config(tmp_path):
    params = list(raw_downsampling.DEFAULT_PARAMS)
    return raw_downsampling.Config(
        influx_url="http://influx.example",
        influx_token="token",
        influx_org="ahara",
        raw_power_bucket="voltage-data",
        raw_env_bucket="environment-data",
        medium_bucket="sensors-medium",
        medium_measurement="sensors",
        power_measurement="voltage_monitoring",
        env_measurement="environment",
        params=params,
        power_fields=list(raw_downsampling.DEFAULT_POWER_FIELDS),
        env_fields=list(raw_downsampling.DEFAULT_ENV_FIELDS),
        env_field_map=dict(raw_downsampling.DEFAULT_ENV_FIELD_MAP),
        start_iso=None,
        end_iso=None,
        days_back=1,
        chunk_minutes=60,
        write_batch_size=5000,
        write_batch_sleep_seconds=0,
        chunk_sleep_seconds=0,
        dry_run=True,
        state_file=tmp_path / "raw-to-medium-state.json",
        interval_seconds=60,
        delay_seconds=60,
        overlap_minutes=5,
        quantile=0.95,
        alpha=0.2,
        target_anomaly_rate=0.05,
        rate_beta=0.25,
        learn_thresholds=True,
        learn_incremental=False,
        ensure_medium_bucket=False,
        medium_retention_seconds=0,
        abs_bounds=raw_downsampling._default_abs_bounds(params),
        initial_minute_thresholds=raw_downsampling._default_minute_thresholds(params),
    )


def _long_config(tmp_path):
    params = list(downsampling.DEFAULT_PARAMS)
    return downsampling.Config(
        influx_url="http://influx.example",
        influx_token="token",
        influx_org="ahara",
        src_bucket="sensors-medium",
        dst_bucket="sensors-long",
        measurement="sensors",
        params=params,
        tags=list(downsampling.DEFAULT_TAGS),
        start_iso=None,
        end_iso=None,
        days_back=1,
        chunk_minutes=360,
        write_batch_size=5000,
        write_batch_sleep_seconds=0,
        chunk_sleep_seconds=0,
        advance_empty_windows=False,
        dry_run=True,
        state_file=tmp_path / "medium-to-long-state.json",
        interval_seconds=3600,
        delay_minutes=10,
        quantile=0.95,
        alpha=0.2,
        target_anomaly_rate=0.05,
        rate_beta=0.25,
        ensure_dst_bucket=True,
        dst_retention_seconds=0,
        abs_bounds=downsampling._default_abs_bounds(params),
        initial_hour_thresholds=downsampling._default_hour_thresholds(params),
    )


def _archive_config(tmp_path):
    return raw_archive.Config(
        influx_url="http://influx.example",
        influx_token="token",
        influx_org="ahara",
        raw_buckets=["environment-data", "voltage-data"],
        medium_bucket="sensors-medium",
        medium_measurement="sensors",
        state_file=tmp_path / "raw-archive-state.json",
        medium_state_file=tmp_path / "raw-to-medium-state.json",
        long_state_file=tmp_path / "medium-to-long-state.json",
        s3_bucket="house-sensors-raw-test",
        s3_prefix="house-sensors/raw",
        aws_region="us-east-1",
        create_s3_bucket=False,
        raw_retention_days=30,
        medium_retention_months=6,
        chunk_hours=24,
        chunk_sleep_seconds=0,
        interval_seconds=3600,
        archive_start_iso=None,
        dry_run=True,
        delete_enabled=True,
    )


def _install_fake_point(monkeypatch):
    created = []

    class FakePoint:
        def __init__(self, measurement):
            self.measurement = measurement
            self.timestamp = None
            self.tags = {}
            self.fields = {}
            created.append(self)

        def time(self, timestamp):
            self.timestamp = timestamp
            return self

        def tag(self, key, value):
            self.tags[key] = value
            return self

        def field(self, key, value):
            self.fields[key] = value
            return self

    monkeypatch.setattr(raw_downsampling, "Point", FakePoint)
    return created


class _FakeRecord:
    def __init__(self, *, values, value, timestamp):
        self.values = values
        self._value = value
        self._timestamp = timestamp

    def get_value(self):
        return self._value

    def get_time(self):
        return self._timestamp


class _FakeHttpResponse:
    def __init__(self, payload: dict):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def read(self):
        return json.dumps(self.payload).encode()


def _install_fake_bucket_api(monkeypatch, module, bucket_name):
    calls = []

    def fake_urlopen(request, timeout):
        calls.append((request.get_method(), request.full_url, request.data))
        if request.get_method() == "GET" and f"name={bucket_name}" in request.full_url:
            raise urllib.error.HTTPError(
                request.full_url,
                404,
                "Not Found",
                hdrs=None,
                fp=io.BytesIO(b'{"code":"not found","message":"bucket not found"}'),
            )
        if request.get_method() == "GET" and "/api/v2/orgs?" in request.full_url:
            return _FakeHttpResponse({"orgs": [{"id": "org-id"}]})
        if request.get_method() == "POST" and request.full_url.endswith("/api/v2/buckets"):
            return _FakeHttpResponse({"id": "bucket-id"})
        raise AssertionError(f"unexpected request: {request.get_method()} {request.full_url}")

    monkeypatch.setattr(module.urllib.request, "urlopen", fake_urlopen)
    return calls


class _FakeWriteApi:
    def __init__(self, calls):
        self.calls = calls

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def write(self, bucket, record):
        self.calls.append((bucket, list(record)))


class _FakeWriteClient:
    def __init__(self, calls):
        self.calls = calls

    def write_api(self, write_options):
        return _FakeWriteApi(self.calls)


class _FakeInfluxClient:
    def __init__(self, *args, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False


def test_oscillation_count_ignores_flat_steps():
    assert downsampling._oscillation_count(np.array([1.0, 2.0, 2.0, 1.0, 3.0, 2.0])) == 3


def test_hour_is_anomaly_checks_bounds_thresholds_and_oscillation():
    abs_bounds = {"voltage": {"min": 110.0, "max": 125.0}}
    thresholds = {"voltage": {"spreadT": 3.0, "stdT": 1.0, "oscT": 4}}

    assert downsampling.hour_is_anomaly("voltage", 109.9, 120.0, 1.0, 0.2, 0, abs_bounds, thresholds)
    assert downsampling.hour_is_anomaly("voltage", 118.0, 124.0, 6.0, 0.2, 0, abs_bounds, thresholds)
    assert downsampling.hour_is_anomaly("voltage", 118.0, 120.0, 1.0, 0.2, 4, abs_bounds, thresholds)
    assert not downsampling.hour_is_anomaly("voltage", 118.0, 120.0, 1.0, 0.2, 1, abs_bounds, thresholds)


def test_update_hour_thresholds_learns_quantiles_and_rate_feedback():
    observations = pd.DataFrame(
        [
            {"_field": "voltage", "hour_min": 119.0, "hour_max": 120.0, "spread": 1.0, "std": 0.1, "osc": 1, "is_anom": 0},
            {"_field": "voltage", "hour_min": 118.0, "hour_max": 121.0, "spread": 3.0, "std": 0.3, "osc": 3, "is_anom": 1},
        ]
    )

    updated = downsampling.update_hour_thresholds(
        observations,
        {"voltage": {"min": 100.0, "max": 130.0}},
        {"voltage": {"spreadT": None, "stdT": None, "oscT": 6}},
        quantile=0.5,
        alpha=1.0,
        target_rate=0.25,
        rate_beta=0.25,
    )

    assert updated["voltage"]["spreadT"] == 2.125
    assert updated["voltage"]["stdT"] == 0.21250000000000002
    assert updated["voltage"]["oscT"] == 2


def test_minute_is_anomaly_checks_bounds_thresholds_and_oscillation():
    abs_bounds = {"voltage": {"min": 110.0, "max": 125.0}}
    thresholds = {"voltage": {"spreadT": 3.0, "stdT": 1.0, "oscT": 4}}

    assert raw_downsampling.minute_is_anomaly("voltage", 109.9, 120.0, 1.0, 0.2, 0, abs_bounds, thresholds)
    assert raw_downsampling.minute_is_anomaly("voltage", 118.0, 124.0, 6.0, 0.2, 0, abs_bounds, thresholds)
    assert raw_downsampling.minute_is_anomaly("voltage", 118.0, 120.0, 1.0, 0.2, 4, abs_bounds, thresholds)
    assert not raw_downsampling.minute_is_anomaly("voltage", 118.0, 120.0, 1.0, 0.2, 1, abs_bounds, thresholds)


def test_raw_to_medium_creates_bucket_when_influx_lookup_returns_404(tmp_path, monkeypatch):
    config = replace(_raw_config(tmp_path), ensure_medium_bucket=True)
    calls = _install_fake_bucket_api(monkeypatch, raw_downsampling, "sensors-medium")

    raw_downsampling.ensure_medium_bucket(config)

    assert [method for method, _, _ in calls] == ["GET", "GET", "POST"]
    assert json.loads(calls[-1][2].decode())["name"] == "sensors-medium"


def test_medium_to_long_creates_bucket_when_influx_lookup_returns_404(tmp_path, monkeypatch):
    config = _long_config(tmp_path)
    calls = _install_fake_bucket_api(monkeypatch, downsampling, "sensors-long")

    downsampling.ensure_destination_bucket(config)

    assert [method for method, _, _ in calls] == ["GET", "GET", "POST"]
    assert json.loads(calls[-1][2].decode())["name"] == "sensors-long"


def test_raw_to_medium_write_batches_points(tmp_path, monkeypatch):
    calls = []
    config = replace(_raw_config(tmp_path), write_batch_size=2)
    points = [object(), object(), object(), object(), object()]
    monkeypatch.setattr(raw_downsampling, "SYNCHRONOUS", object())

    assert raw_downsampling._write_sync(config, _FakeWriteClient(calls), points) == 5
    assert [bucket for bucket, _ in calls] == ["sensors-medium", "sensors-medium", "sensors-medium"]
    assert [len(batch) for _, batch in calls] == [2, 2, 1]


def test_medium_to_long_write_batches_points(tmp_path, monkeypatch):
    calls = []
    config = replace(_long_config(tmp_path), write_batch_size=2)
    points = [object(), object(), object(), object(), object()]
    monkeypatch.setattr(downsampling, "SYNCHRONOUS", object())

    assert downsampling._write_sync(config, _FakeWriteClient(calls), points) == 5
    assert [bucket for bucket, _ in calls] == ["sensors-long", "sensors-long", "sensors-long"]
    assert [len(batch) for _, batch in calls] == [2, 2, 1]


def test_medium_to_long_does_not_advance_empty_source_window(tmp_path, monkeypatch):
    config = replace(
        _long_config(tmp_path),
        dry_run=False,
        ensure_dst_bucket=False,
        start_iso="2026-01-01T00:00:00Z",
        end_iso="2026-01-01T01:00:00Z",
    )
    monkeypatch.setattr(downsampling, "_require_influx_client", lambda: _FakeInfluxClient)
    monkeypatch.setattr(
        downsampling,
        "process_chunk",
        lambda config, ic, start, stop, hour_thresholds: (
            {"chunks": 1, "hours": 1, "series": 0, "anom_series": 0, "wrote": 0, "wrote_1s": 0},
            hour_thresholds,
        ),
    )

    result = downsampling.run_once(config)

    assert result["series"] == 0
    assert not config.state_file.exists()


def test_raw_to_medium_resets_legacy_watermark_when_bucket_identity_missing(tmp_path):
    config = _raw_config(tmp_path)
    thresholds = raw_downsampling._default_minute_thresholds(config.params)
    thresholds["voltage"] = {"spreadT": 1.5, "stdT": 0.5, "oscT": 3}
    state = {
        "minute_thresholds": thresholds,
        "last_stop_iso": "2026-06-30T00:00:00Z",
        "coverage_start_iso": "2026-06-01T00:00:00Z",
        "coverage_stop_iso": "2026-06-30T00:00:00Z",
        "medium_bucket_id": None,
        "medium_bucket_name": config.medium_bucket,
    }

    reset = raw_downsampling.sync_medium_bucket_identity(config, state, "new-medium-bucket-id")

    assert reset
    assert state["medium_bucket_id"] == "new-medium-bucket-id"
    assert state["medium_bucket_name"] == "sensors-medium"
    assert state["last_stop_iso"] is None
    assert state["coverage_start_iso"] is None
    assert state["coverage_stop_iso"] is None
    assert state["minute_thresholds"]["voltage"] == {"spreadT": 1.5, "stdT": 0.5, "oscT": 3}


def test_medium_to_long_resets_watermark_when_destination_bucket_identity_changes(tmp_path):
    config = _long_config(tmp_path)
    thresholds = downsampling._default_hour_thresholds(config.params)
    thresholds["voltage"] = {"spreadT": 2.5, "stdT": 0.8, "oscT": 4}
    state = {
        "hour_thresholds": thresholds,
        "last_stop_iso": "2026-06-30T00:00:00Z",
        "coverage_start_iso": "2026-06-01T00:00:00Z",
        "coverage_stop_iso": "2026-06-30T00:00:00Z",
        "dst_bucket_id": "old-long-bucket-id",
        "dst_bucket_name": config.dst_bucket,
    }

    reset = downsampling.sync_destination_bucket_identity(config, state, "new-long-bucket-id")

    assert reset
    assert state["dst_bucket_id"] == "new-long-bucket-id"
    assert state["dst_bucket_name"] == "sensors-long"
    assert state["last_stop_iso"] is None
    assert state["coverage_start_iso"] is None
    assert state["coverage_stop_iso"] is None
    assert state["hour_thresholds"]["voltage"] == {"spreadT": 2.5, "stdT": 0.8, "oscT": 4}


def test_update_minute_thresholds_learns_quantiles_and_rate_feedback():
    observations = pd.DataFrame(
        [
            {"_field": "voltage", "minute_min": 119.0, "minute_max": 120.0, "spread": 1.0, "std": 0.1, "osc": 1, "is_anom": 0},
            {"_field": "voltage", "minute_min": 118.0, "minute_max": 121.0, "spread": 3.0, "std": 0.3, "osc": 3, "is_anom": 1},
        ]
    )

    updated = raw_downsampling.update_minute_thresholds(
        observations,
        {"voltage": {"min": 100.0, "max": 130.0}},
        {"voltage": {"spreadT": None, "stdT": None, "oscT": 6}},
        quantile=0.5,
        alpha=1.0,
        target_rate=0.25,
        rate_beta=0.25,
    )

    assert updated["voltage"]["spreadT"] == 2.125
    assert updated["voltage"]["stdT"] == 0.21250000000000002
    assert updated["voltage"]["oscT"] == 2


def test_build_medium_points_aggregates_env_and_preserves_voltage_anomalies(tmp_path, monkeypatch):
    points = _install_fake_point(monkeypatch)
    config = _raw_config(tmp_path)
    abs_bounds = raw_downsampling._default_abs_bounds(config.params)
    thresholds = raw_downsampling._default_minute_thresholds(config.params)
    thresholds["humidity"] = {"spreadT": 5.0, "stdT": 5.0, "oscT": 8}
    thresholds["voltage"] = {"spreadT": 2.0, "stdT": 10.0, "oscT": 8}

    env_frame = pd.DataFrame(
        [
            {
                "_time": pd.Timestamp("2026-06-30T00:00:01Z"),
                "_value": 40.0,
                "_field": "humidity",
                "device_name": None,
                "device_id": "env-1",
                "location": "office",
            },
            {
                "_time": pd.Timestamp("2026-06-30T00:00:30Z"),
                "_value": 40.1,
                "_field": "humidity",
                "device_name": None,
                "device_id": "env-1",
                "location": "office",
            },
        ]
    )
    power_frame = pd.DataFrame(
        [
            {
                "_time": pd.Timestamp("2026-06-30T00:00:01Z"),
                "_value": 120.0,
                "_field": "voltage",
                "device_name": "Chris Office Smart Plug",
                "device_id": None,
                "location": None,
            },
            {
                "_time": pd.Timestamp("2026-06-30T00:00:20Z"),
                "_value": 110.0,
                "_field": "voltage",
                "device_name": "Chris Office Smart Plug",
                "device_id": None,
                "location": None,
            },
            {
                "_time": pd.Timestamp("2026-06-30T00:00:40Z"),
                "_value": 130.0,
                "_field": "voltage",
                "device_name": "Chris Office Smart Plug",
                "device_id": None,
                "location": None,
            },
        ]
    )

    env_points, _, env_stats = raw_downsampling.build_medium_points(config, env_frame, False, abs_bounds, thresholds)
    power_points, _, power_stats = raw_downsampling.build_medium_points(config, power_frame, True, abs_bounds, thresholds)

    assert env_stats == {"series": 1, "anomalies": 0}
    assert len(env_points) == 4
    assert {point.tags["stat"] for point in env_points} == {"min", "max", "mean", "computed"}
    assert {point.tags["resolution"] for point in env_points} == {"1m"}
    assert {point.tags["domain"] for point in env_points} == {"environment"}
    assert {point.tags["sensor_location"] for point in env_points} == {"office"}
    assert {point.fields["humidity"] for point in env_points} == {40.0, 40.05, 40.1}

    assert power_stats == {"series": 1, "anomalies": 1}
    assert len(power_points) == 6
    assert {point.tags["stat"] for point in power_points} == {"raw", "computed"}
    assert {point.tags["resolution"] for point in power_points} == {"1s"}
    assert {point.tags["domain"] for point in power_points} == {"power"}
    assert {point.tags["sensor_id"] for point in power_points} == {"CHRIS_OFFICE_SMART_PLUG"}
    assert len(points) == 10


def test_raw_archive_line_protocol_preserves_measurement_tags_field_and_time():
    timestamp = dt.datetime(2026, 6, 30, 0, 0, tzinfo=dt.UTC)
    record = _FakeRecord(
        values={
            "result": "_result",
            "table": 0,
            "_measurement": "voltage_monitoring",
            "_field": "voltage",
            "device_name": "Office Plug",
            "location": "chris office",
        },
        value=120.5,
        timestamp=timestamp,
    )

    line = raw_archive.record_to_line_protocol(record)

    assert line == "voltage_monitoring,device_name=Office\\ Plug,location=chris\\ office voltage=120.5 1782777600000000000"


def test_raw_archive_retention_windows_wait_for_downsampling_watermarks(tmp_path):
    config = _archive_config(tmp_path)
    now = dt.datetime(2026, 6, 30, 12, 30, tzinfo=dt.UTC)
    medium = raw_archive.Coverage(
        start=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        stop=dt.datetime(2026, 6, 20, tzinfo=dt.UTC),
    )
    long = raw_archive.Coverage(
        start=dt.datetime(2026, 2, 1, tzinfo=dt.UTC),
        stop=dt.datetime(2026, 6, 15, tzinfo=dt.UTC),
    )

    assert raw_archive.raw_export_stop(config, now, medium, long) == dt.datetime(2026, 5, 31, 12, 0, tzinfo=dt.UTC)
    assert raw_archive.medium_cleanup_stop(config, now, long) == dt.datetime(2025, 12, 30, 12, 0, tzinfo=dt.UTC)
    assert raw_archive.coverage_gated_start(dt.datetime(1970, 1, 1, tzinfo=dt.UTC), medium, long) == dt.datetime(2026, 2, 1, tzinfo=dt.UTC)
    assert raw_archive.raw_export_stop(config, now, raw_archive.Coverage(start=None, stop=None), long) is None
    assert raw_archive.coverage_gated_start(dt.datetime(1970, 1, 1, tzinfo=dt.UTC), raw_archive.Coverage(start=None, stop=now)) is None


def test_raw_archive_delete_disabled_does_not_advance_delete_watermarks(tmp_path, monkeypatch):
    config = replace(_archive_config(tmp_path), delete_enabled=False)
    state = {
        "raw_exports": {
            "environment-data": {"last_stop_iso": "2026-05-31T00:00:00Z"},
        },
        "raw_deletes": {},
        "medium_delete": {},
    }
    medium = raw_archive.Coverage(
        start=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        stop=dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
    )
    long = raw_archive.Coverage(
        start=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        stop=dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
    )

    monkeypatch.setattr(
        raw_archive,
        "_influx_api",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("delete API should not be called")),
    )

    assert raw_archive.cleanup_raw(config, state, medium, long) == 0
    assert raw_archive.cleanup_medium(config, state, long, dt.datetime(2026, 5, 31, tzinfo=dt.UTC)) == 0
    assert state["raw_deletes"] == {}
    assert state["medium_delete"] == {}


def test_raw_archive_uses_existing_export_watermark_without_discovery(tmp_path, monkeypatch):
    config = replace(_archive_config(tmp_path), raw_buckets=["environment-data"], dry_run=False)
    state = {
        "raw_exports": {
            "environment-data": {"last_stop_iso": "2026-01-01T00:00:00Z"},
        },
    }
    exported = []

    monkeypatch.setattr(
        raw_archive,
        "discover_bucket_start",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("discovery should not run with a saved watermark")),
    )

    def fake_export(config, ic, s3, bucket, start, stop):
        exported.append((bucket, start, stop))
        return 0

    monkeypatch.setattr(raw_archive, "export_raw_chunk", fake_export)

    result = raw_archive.archive_raw(config, state, object(), object(), dt.datetime(2026, 1, 2, tzinfo=dt.UTC))

    assert result == {"chunks": 1, "rows": 0}
    assert exported == [
        (
            "environment-data",
            dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
            dt.datetime(2026, 1, 2, tzinfo=dt.UTC),
        )
    ]
    assert state["raw_exports"]["environment-data"]["last_stop_iso"] == "2026-01-02T00:00:00Z"
    assert state["raw_exports"]["environment-data"]["chunks"] == [
        {
            "start_iso": "2026-01-01T00:00:00Z",
            "stop_iso": "2026-01-02T00:00:00Z",
            "rows": 0,
            "verified_empty": True,
        }
    ]


class _FakeTable:
    def __init__(self, records):
        self.records = records


class _FakeQueryApi:
    def __init__(self, tables):
        self.tables = tables
        self.queries = []

    def query(self, flux):
        self.queries.append(flux)
        return self.tables


class _FakeQueryClient:
    def __init__(self, query_api):
        self._query_api = query_api

    def query_api(self):
        return self._query_api


class _FakeS3:
    def __init__(self, objects: dict[str, int]):
        self.objects = dict(objects)
        self.head_calls: list[tuple[str, str]] = []

    def head_object(self, Bucket, Key):
        self.head_calls.append((Bucket, Key))
        if Key not in self.objects:
            raise KeyError(f"404 Not Found: {Key}")
        return {"ContentLength": self.objects[Key]}


def test_discover_bucket_start_ungroups_before_sort_and_limit(tmp_path):
    config = _archive_config(tmp_path)
    later = dt.datetime(2026, 3, 10, 5, 30, tzinfo=dt.UTC)
    earlier = dt.datetime(2026, 1, 15, 14, 45, tzinfo=dt.UTC)
    query_api = _FakeQueryApi(
        [
            _FakeTable([_FakeRecord(values={}, value=1.0, timestamp=later)]),
            _FakeTable([_FakeRecord(values={}, value=2.0, timestamp=earlier)]),
        ]
    )
    stop = dt.datetime(2026, 6, 1, tzinfo=dt.UTC)

    discovered = raw_archive.discover_bucket_start(config, _FakeQueryClient(query_api), "voltage-data", stop)

    assert discovered == dt.datetime(2026, 1, 15, 14, 0, tzinfo=dt.UTC)
    assert len(query_api.queries) == 1
    flux = query_api.queries[0]
    assert "|> group()" in flux
    assert flux.index("|> group()") < flux.index('|> sort(columns: ["_time"])') < flux.index("|> limit(n: 1)")


def test_timestamp_ns_uses_exact_integer_nanosecond_math():
    # Float64 multiplication (timestamp() * 1e9) loses precision on microsecond 1 in 2026 (gives ...001024).
    ts_one_us = dt.datetime(2026, 6, 30, 0, 0, 0, 1, tzinfo=dt.UTC)
    ts_max_us = dt.datetime(2026, 6, 30, 0, 0, 0, 999_999, tzinfo=dt.UTC)

    assert raw_archive._timestamp_ns(ts_one_us) == 1_782_777_600_000_001_000
    assert raw_archive._timestamp_ns(ts_max_us) == 1_782_777_600_999_999_000
    assert raw_archive._timestamp_ns("2026-06-30T00:00:00.123456789Z") == 1_782_777_600_123_456_789
    assert raw_archive._timestamp_ns("2026-06-29T20:00:00.000000007-04:00") == 1_782_777_600_000_000_007
    assert raw_archive._timestamp_ns(pd.Timestamp("2026-06-30T00:00:00.123456789Z")) == 1_782_777_600_123_456_789


def test_raw_archive_delete_predicates_protect_house_events_and_support_env_override(tmp_path, monkeypatch):
    config = _archive_config(tmp_path)

    assert raw_archive.raw_delete_predicates(config, "voltage-data") == ['_measurement="voltage_monitoring"']
    assert raw_archive.raw_delete_predicates(config, "environment-data") == ['_measurement="environment"']

    monkeypatch.setenv("INFLUX_URL", "http://influx.example")
    monkeypatch.setenv("INFLUX_TOKEN", "token")
    monkeypatch.setenv("INFLUX_ORG", "ahara")
    monkeypatch.setenv("RAW_ARCHIVE_S3_BUCKET", "house-sensors-raw-test")
    monkeypatch.setenv(
        "RAW_ARCHIVE_BUCKET_MEASUREMENTS",
        json.dumps({"voltage-data": ["voltage_monitoring", "power_aux"], "environment-data": "env_v2"}),
    )
    loaded = raw_archive.load_config(argparse.Namespace(start=None, dry_run=False))
    assert raw_archive.raw_delete_predicates(loaded, "voltage-data") == [
        '_measurement="voltage_monitoring"',
        '_measurement="power_aux"',
    ]
    assert raw_archive.raw_delete_predicates(loaded, "environment-data") == ['_measurement="env_v2"']

    with pytest.raises(ValueError, match="Refusing unqualified delete"):
        raw_archive.raw_delete_predicates(config, "unknown-bucket")

    live_config = replace(config, dry_run=False, delete_enabled=True)
    with pytest.raises(ValueError, match="Refusing unqualified delete"):
        raw_archive.delete_window(
            live_config,
            "voltage-data",
            dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
            dt.datetime(2026, 1, 2, tzinfo=dt.UTC),
            predicate="",
        )


def test_raw_archive_cleanup_uses_measurement_predicates_chunked_windows_timeout_and_retention_cap(tmp_path, monkeypatch):
    config = replace(
        _archive_config(tmp_path),
        raw_buckets=["voltage-data", "environment-data"],
        chunk_hours=6,
        raw_retention_days=30,
        dry_run=False,
        delete_enabled=True,
    )
    # Retention cap: now is 2026-06-01T12:30Z -> retention_stop is 2026-05-02T12:00Z.
    # State drifted past retention to 2026-05-03T00:00Z; cleanup must stop at 2026-05-02T12:00Z!
    now = dt.datetime(2026, 6, 1, 12, 30, tzinfo=dt.UTC)
    v_start = dt.datetime(2026, 5, 2, 0, 0, tzinfo=dt.UTC)
    v_mid = dt.datetime(2026, 5, 2, 6, 0, tzinfo=dt.UTC)
    v_ret = dt.datetime(2026, 5, 2, 12, 0, tzinfo=dt.UTC)
    v_drift = dt.datetime(2026, 5, 3, 0, 0, tzinfo=dt.UTC)

    v_key_1 = raw_archive._archive_key(config, "voltage-data", v_start, v_mid)
    v_key_2 = raw_archive._archive_key(config, "voltage-data", v_mid, v_ret)
    e_key_1 = raw_archive._archive_key(config, "environment-data", v_start, v_mid)

    state = {
        "raw_exports": {
            "voltage-data": {
                "start_iso": "2026-05-02T00:00:00Z",
                "last_stop_iso": "2026-05-03T00:00:00Z",
                "chunks": [
                    {"start_iso": "2026-05-02T00:00:00Z", "stop_iso": "2026-05-02T06:00:00Z", "rows": 100, "verified_empty": False, "s3_key": v_key_1},
                    {"start_iso": "2026-05-02T06:00:00Z", "stop_iso": "2026-05-02T12:00:00Z", "rows": 200, "verified_empty": False, "s3_key": v_key_2},
                    {
                        "start_iso": "2026-05-02T12:00:00Z",
                        "stop_iso": "2026-05-03T00:00:00Z",
                        "rows": 300,
                        "verified_empty": False,
                        "s3_key": "should-not-touch",
                    },
                ],
            },
            "environment-data": {
                "start_iso": "2026-05-02T00:00:00Z",
                "last_stop_iso": "2026-05-03T00:00:00Z",
                "chunks": [
                    {"start_iso": "2026-05-02T00:00:00Z", "stop_iso": "2026-05-02T06:00:00Z", "rows": 50, "verified_empty": False, "s3_key": e_key_1},
                    {"start_iso": "2026-05-02T06:00:00Z", "stop_iso": "2026-05-02T12:00:00Z", "rows": 0, "verified_empty": True},
                ],
            },
        },
        "raw_deletes": {},
        "medium_delete": {},
    }
    medium = raw_archive.Coverage(
        start=dt.datetime(2026, 5, 1, tzinfo=dt.UTC),
        stop=v_drift,
        bucket_id="medium-id-1",
        bucket_name="sensors-medium",
    )
    long = raw_archive.Coverage(
        start=dt.datetime(2026, 5, 1, tzinfo=dt.UTC),
        stop=v_drift,
        bucket_id="long-id-1",
        bucket_name="sensors-long",
    )
    s3 = _FakeS3({v_key_1: 1024, v_key_2: 2048, e_key_1: 512})

    api_calls = []

    def fake_influx_api(cfg, method, path, payload=None, *, timeout=30, not_found_ok=False):
        api_calls.append((method, path, payload, timeout))
        if method == "GET" and "name=sensors-medium" in path:
            return {"buckets": [{"name": "sensors-medium", "id": "medium-id-1"}]}
        if method == "GET" and "name=sensors-long" in path:
            return {"buckets": [{"name": "sensors-long", "id": "long-id-1"}]}
        if method == "POST" and path.startswith("/api/v2/delete?"):
            return {}
        raise AssertionError(f"unexpected api call: {method} {path}")

    monkeypatch.setattr(raw_archive, "_influx_api", fake_influx_api)

    deleted = raw_archive.cleanup_raw(config, state, medium, long, s3=s3, now=now)

    assert deleted == 4
    delete_calls = [(path, payload, timeout) for method, path, payload, timeout in api_calls if method == "POST"]
    assert len(delete_calls) == 4
    assert all(timeout == 180 for _, _, timeout in delete_calls)

    # voltage-data deletes MUST pass _measurement="voltage_monitoring" (protecting house_events)
    voltage_deletes = [(payload["start"], payload["stop"], payload["predicate"]) for path, payload, _ in delete_calls if "bucket=voltage-data" in path]
    assert voltage_deletes == [
        ("2026-05-02T00:00:00Z", "2026-05-02T06:00:00Z", '_measurement="voltage_monitoring"'),
        ("2026-05-02T06:00:00Z", "2026-05-02T12:00:00Z", '_measurement="voltage_monitoring"'),
    ]
    # environment-data deletes MUST pass _measurement="environment" and allow verified 0-row chunk
    env_deletes = [(payload["start"], payload["stop"], payload["predicate"]) for path, payload, _ in delete_calls if "bucket=environment-data" in path]
    assert env_deletes == [
        ("2026-05-02T00:00:00Z", "2026-05-02T06:00:00Z", '_measurement="environment"'),
        ("2026-05-02T06:00:00Z", "2026-05-02T12:00:00Z", '_measurement="environment"'),
    ]
    # Watermarks stopped at retention cap (2026-05-02T12:00:00Z), not drifted 2026-05-03T00:00:00Z
    assert state["raw_deletes"]["voltage-data"]["last_stop_iso"] == "2026-05-02T12:00:00Z"
    assert state["raw_deletes"]["environment-data"]["last_stop_iso"] == "2026-05-02T12:00:00Z"
    # Pruned deleted chunks while keeping future un-deleted chunks
    assert len(state["raw_exports"]["voltage-data"]["chunks"]) == 1
    assert state["raw_exports"]["voltage-data"]["chunks"][0]["start_iso"] == "2026-05-02T12:00:00Z"


def test_raw_archive_s3_verification_refuses_delete_on_missing_or_zero_byte_object(tmp_path, monkeypatch):
    config = replace(
        _archive_config(tmp_path),
        raw_buckets=["voltage-data"],
        chunk_hours=6,
        dry_run=False,
        delete_enabled=True,
    )
    now = dt.datetime(2026, 6, 1, 0, 0, tzinfo=dt.UTC)
    c0 = dt.datetime(2026, 5, 1, 0, 0, tzinfo=dt.UTC)
    c1 = dt.datetime(2026, 5, 1, 6, 0, tzinfo=dt.UTC)
    c2 = dt.datetime(2026, 5, 1, 12, 0, tzinfo=dt.UTC)
    key_1 = raw_archive._archive_key(config, "voltage-data", c0, c1)
    key_2 = raw_archive._archive_key(config, "voltage-data", c1, c2)

    medium = raw_archive.Coverage(start=c0, stop=c2, bucket_id="med-id", bucket_name="sensors-medium")
    long = raw_archive.Coverage(start=c0, stop=c2, bucket_id="long-id", bucket_name="sensors-long")

    delete_calls = []

    def fake_influx_api(cfg, method, path, payload=None, *, timeout=30, not_found_ok=False):
        if method == "GET" and "name=sensors-medium" in path:
            return {"buckets": [{"name": "sensors-medium", "id": "med-id"}]}
        if method == "GET" and "name=sensors-long" in path:
            return {"buckets": [{"name": "sensors-long", "id": "long-id"}]}
        if method == "POST":
            delete_calls.append((path, payload))
            return {}
        raise AssertionError(f"unexpected call: {method} {path}")

    monkeypatch.setattr(raw_archive, "_influx_api", fake_influx_api)

    # Case 1: missing object in S3 -> refuses delete completely
    state_missing = {
        "raw_exports": {
            "voltage-data": {
                "start_iso": "2026-05-01T00:00:00Z",
                "last_stop_iso": "2026-05-01T06:00:00Z",
                "chunks": [{"start_iso": "2026-05-01T00:00:00Z", "stop_iso": "2026-05-01T06:00:00Z", "rows": 10, "verified_empty": False, "s3_key": key_1}],
            }
        },
        "raw_deletes": {},
        "medium_delete": {},
    }
    assert raw_archive.cleanup_raw(config, state_missing, medium, long, s3=_FakeS3({}), now=now) == 0
    assert delete_calls == []
    assert state_missing["raw_deletes"] == {}

    # Case 2: 0-byte object in S3 -> refuses delete completely
    assert raw_archive.cleanup_raw(config, state_missing, medium, long, s3=_FakeS3({key_1: 0}), now=now) == 0
    assert delete_calls == []
    assert state_missing["raw_deletes"] == {}

    # Case 3: chunk 1 valid, chunk 2 missing -> deletes chunk 1, refuses chunk 2, stops watermark at c1
    state_partial = {
        "raw_exports": {
            "voltage-data": {
                "start_iso": "2026-05-01T00:00:00Z",
                "last_stop_iso": "2026-05-01T12:00:00Z",
                "chunks": [
                    {"start_iso": "2026-05-01T00:00:00Z", "stop_iso": "2026-05-01T06:00:00Z", "rows": 10, "verified_empty": False, "s3_key": key_1},
                    {"start_iso": "2026-05-01T06:00:00Z", "stop_iso": "2026-05-01T12:00:00Z", "rows": 15, "verified_empty": False, "s3_key": key_2},
                ],
            }
        },
        "raw_deletes": {},
        "medium_delete": {},
    }
    assert raw_archive.cleanup_raw(config, state_partial, medium, long, s3=_FakeS3({key_1: 256}), now=now) == 1
    assert len(delete_calls) == 1
    assert state_partial["raw_deletes"]["voltage-data"]["last_stop_iso"] == "2026-05-01T06:00:00Z"


def test_raw_archive_refuses_delete_when_derived_bucket_missing_or_id_mismatched(tmp_path, monkeypatch):
    config = replace(
        _archive_config(tmp_path),
        raw_buckets=["voltage-data"],
        chunk_hours=6,
        dry_run=False,
        delete_enabled=True,
    )
    now = dt.datetime(2026, 6, 1, 0, 0, tzinfo=dt.UTC)
    c0 = dt.datetime(2026, 5, 1, 0, 0, tzinfo=dt.UTC)
    c1 = dt.datetime(2026, 5, 1, 6, 0, tzinfo=dt.UTC)
    key_1 = raw_archive._archive_key(config, "voltage-data", c0, c1)
    state = {
        "raw_exports": {
            "voltage-data": {
                "start_iso": "2026-05-01T00:00:00Z",
                "last_stop_iso": "2026-05-01T06:00:00Z",
                "chunks": [{"start_iso": "2026-05-01T00:00:00Z", "stop_iso": "2026-05-01T06:00:00Z", "rows": 10, "verified_empty": False, "s3_key": key_1}],
            }
        },
        "raw_deletes": {},
        "medium_delete": {},
    }
    s3 = _FakeS3({key_1: 512})

    def fake_influx_mismatch(cfg, method, path, payload=None, *, timeout=30, not_found_ok=False):
        if method == "GET" and "name=sensors-medium" in path:
            return {"buckets": [{"name": "sensors-medium", "id": "recreated-med-id"}]}
        if method == "GET" and "name=sensors-long" in path:
            return {"buckets": [{"name": "sensors-long", "id": "long-id"}]}
        raise AssertionError("delete API must not be called when derived bucket ID mismatches")

    monkeypatch.setattr(raw_archive, "_influx_api", fake_influx_mismatch)

    medium = raw_archive.Coverage(start=c0, stop=c1, bucket_id="old-med-id", bucket_name="sensors-medium")
    long = raw_archive.Coverage(start=c0, stop=c1, bucket_id="long-id", bucket_name="sensors-long")
    assert raw_archive.cleanup_raw(config, state, medium, long, s3=s3, now=now) == 0
    assert state["raw_deletes"] == {}

    # Missing sensors-long bucket blocks cleanup_medium too
    def fake_influx_missing_long(cfg, method, path, payload=None, *, timeout=30, not_found_ok=False):
        if method == "GET" and "name=sensors-long" in path:
            return {"buckets": []}
        raise AssertionError("delete API must not be called when sensors-long is missing")

    monkeypatch.setattr(raw_archive, "_influx_api", fake_influx_missing_long)
    assert raw_archive.cleanup_medium(config, state, long, c1, now=now) == 0
    assert state["medium_delete"] == {}


def test_medium_to_long_caps_stop_at_medium_coverage_and_waits_when_missing(tmp_path):
    medium_state = tmp_path / "raw_to_medium_state.json"
    config = replace(
        _long_config(tmp_path),
        medium_state_file=medium_state,
        days_back=365,
    )
    long_state = {
        "last_stop_iso": "2026-01-01T00:00:00Z",
        "coverage_start_iso": "2026-01-01T00:00:00Z",
        "coverage_stop_iso": "2026-01-01T00:00:00Z",
    }

    # Missing medium state file -> must refuse to run rather than outrunning medium
    with pytest.raises(ValueError, match="no coverage_stop_iso"):
        downsampling.select_window(config, long_state)

    # Medium state with null coverage_stop_iso -> must wait
    medium_state.write_text(json.dumps({"coverage_start_iso": None, "coverage_stop_iso": None}))
    with pytest.raises(ValueError, match="no coverage_stop_iso"):
        downsampling.select_window(config, long_state)

    # Medium state at 2026-01-03T12:45:00Z -> long stop must be floored and capped at 2026-01-03T12:00:00Z
    medium_state.write_text(
        json.dumps(
            {
                "coverage_start_iso": "2026-01-01T00:00:00Z",
                "coverage_stop_iso": "2026-01-03T12:45:00Z",
            }
        )
    )
    start, stop = downsampling.select_window(config, long_state)
    assert start == dt.datetime(2026, 1, 1, 0, 0, tzinfo=dt.UTC)
    assert stop == dt.datetime(2026, 1, 3, 12, 0, tzinfo=dt.UTC)

    # Explicit end_iso beyond medium coverage is also capped at medium coverage_stop_iso
    explicit_cfg = replace(config, start_iso="2026-01-01T00:00:00Z", end_iso="2026-06-01T00:00:00Z")
    start2, stop2 = downsampling.select_window(explicit_cfg, long_state)
    assert start2 == dt.datetime(2026, 1, 1, 0, 0, tzinfo=dt.UTC)
    assert stop2 == dt.datetime(2026, 1, 3, 12, 0, tzinfo=dt.UTC)


def test_medium_to_long_advances_confirmed_empty_windows_up_to_medium_coverage_stop(tmp_path, monkeypatch):
    medium_state = tmp_path / "raw_to_medium_state.json"
    medium_state.write_text(
        json.dumps(
            {
                "coverage_start_iso": "2026-01-01T00:00:00Z",
                "coverage_stop_iso": "2026-01-01T12:00:00Z",
            }
        )
    )
    config = replace(
        _long_config(tmp_path),
        dry_run=False,
        ensure_dst_bucket=False,
        advance_empty_windows=False,
        chunk_minutes=360,
        start_iso="2026-01-01T00:00:00Z",
        end_iso="2026-01-02T00:00:00Z",
        medium_state_file=medium_state,
    )
    monkeypatch.setattr(downsampling, "_require_influx_client", lambda: _FakeInfluxClient)
    scanned = []

    def fake_process_chunk(cfg, ic, start, stop, hour_thresholds):
        scanned.append((start, stop))
        return (
            {"hours": 6, "series": 0, "anom_series": 0, "wrote": 0, "wrote_1s": 0},
            hour_thresholds,
        )

    monkeypatch.setattr(downsampling, "process_chunk", fake_process_chunk)

    result = downsampling.run_once(config)

    # Capped at medium coverage_stop (12:00), processed 2 x 6h empty chunks, and advanced state!
    assert result["chunks"] == 2
    assert scanned == [
        (dt.datetime(2026, 1, 1, 0, 0, tzinfo=dt.UTC), dt.datetime(2026, 1, 1, 6, 0, tzinfo=dt.UTC)),
        (dt.datetime(2026, 1, 1, 6, 0, tzinfo=dt.UTC), dt.datetime(2026, 1, 1, 12, 0, tzinfo=dt.UTC)),
    ]
    saved = json.loads(config.state_file.read_text())
    assert saved["last_stop_iso"] == "2026-01-01T12:00:00Z"
    assert saved["coverage_stop_iso"] == "2026-01-01T12:00:00Z"
    assert saved["coverage_start_iso"] == "2026-01-01T00:00:00Z"


def test_medium_to_long_load_config_reads_medium_state_file(tmp_path, monkeypatch):
    medium_state = tmp_path / "raw_to_medium_state.json"
    monkeypatch.setenv("INFLUX_URL", "http://influx.example")
    monkeypatch.setenv("INFLUX_TOKEN", "token")
    monkeypatch.setenv("INFLUX_ORG", "ahara")
    monkeypatch.setenv("DOWNSAMPLE_MEDIUM_STATE_FILE", str(medium_state))

    cfg = downsampling.load_config(argparse.Namespace(start=None, end=None, days_back=None, dry_run=False))
    assert cfg.medium_state_file == medium_state


def test_raw_archive_s3_verification_checks_legacy_state_without_chunk_manifest(tmp_path):
    config = replace(_archive_config(tmp_path), chunk_hours=6)
    start = dt.datetime(2026, 5, 1, 0, 0, tzinfo=dt.UTC)
    mid = dt.datetime(2026, 5, 1, 6, 0, tzinfo=dt.UTC)
    stop = dt.datetime(2026, 5, 1, 12, 0, tzinfo=dt.UTC)
    key_1 = raw_archive._archive_key(config, "voltage-data", start, mid)
    key_2 = raw_archive._archive_key(config, "voltage-data", mid, stop)
    legacy_state = {"raw_exports": {"voltage-data": {"last_stop_iso": "2026-05-01T12:00:00Z"}}}

    assert raw_archive.verify_s3_archive_window(config, _FakeS3({key_1: 128, key_2: 256}), legacy_state, "voltage-data", start, stop)
    assert not raw_archive.verify_s3_archive_window(config, _FakeS3({key_1: 128}), legacy_state, "voltage-data", start, stop)
    assert not raw_archive.verify_s3_archive_window(config, _FakeS3({key_1: 128, key_2: 0}), legacy_state, "voltage-data", start, stop)


def test_raw_archive_load_coverage_reads_bucket_identity(tmp_path):
    med_path = tmp_path / "medium.json"
    long_path = tmp_path / "long.json"
    med_path.write_text(
        json.dumps(
            {
                "coverage_start_iso": "2026-01-01T00:00:00Z",
                "coverage_stop_iso": "2026-02-01T00:00:00Z",
                "medium_bucket_id": "med-123",
                "medium_bucket_name": "sensors-medium",
            }
        )
    )
    long_path.write_text(
        json.dumps(
            {
                "coverage_start_iso": "2026-01-01T00:00:00Z",
                "coverage_stop_iso": "2026-01-15T00:00:00Z",
                "dst_bucket_id": "long-456",
                "dst_bucket_name": "sensors-long",
            }
        )
    )

    med = raw_archive.load_coverage(med_path)
    lng = raw_archive.load_coverage(long_path)
    assert med.bucket_id == "med-123"
    assert med.bucket_name == "sensors-medium"
    assert lng.bucket_id == "long-456"
    assert lng.bucket_name == "sensors-long"
