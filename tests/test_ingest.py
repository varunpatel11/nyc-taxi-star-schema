"""Tests for the ingest CLI. All HTTP is mocked with ``responses``; nothing touches the network."""

from __future__ import annotations

import hashlib
import json
from itertools import count
from pathlib import Path

import pytest
import responses

from nyc_taxi import ingest

BASE = "https://tlc.example.test"
TRIP_URL = f"{BASE}/trip-data/yellow_tripdata_2024-01.parquet"
ZONE_URL = f"{BASE}/misc/taxi_zone_lookup.csv"
PAYLOAD = b"PAR1" + b"x" * 2048 + b"PAR1"


def fake_clock():
    ticks = count(1)
    return lambda: f"2024-03-01 00:00:{next(ticks):02d}.000000"


def mock_file(url: str, body: bytes, etag: str = '"v1"') -> None:
    headers = {"ETag": etag}
    responses.add(responses.HEAD, url, headers={**headers, "Content-Length": str(len(body))})
    responses.add(responses.GET, url, body=body, headers=headers)


def get_calls(url: str) -> int:
    return sum(1 for c in responses.calls if c.request.method == "GET" and c.request.url == url)


def run(tmp_path: Path, clock, **kwargs) -> dict[str, str]:
    return ingest.ingest(
        ["2024-01"],
        tmp_path,
        base_url=BASE,
        include_zones=False,
        now=clock,
        session=ingest.make_session(0),
        **kwargs,
    )


def manifest_entry(raw_dir: Path, name: str = "yellow_tripdata_2024-01.parquet") -> dict:
    rows = json.loads((raw_dir / ingest.MANIFEST_NAME).read_text())
    return next(r for r in rows if r["name"] == name)


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (["2024-01"], ["2024-01"]),
        (["2023-11..2024-02"], ["2023-11", "2023-12", "2024-01", "2024-02"]),
        (["2024-02", "2024-01", "2024-01..2024-02"], ["2024-01", "2024-02"]),
    ],
)
def test_parse_months(values, expected):
    assert ingest.parse_months(values) == expected


@pytest.mark.parametrize("bad", ["2024-13", "2024-1", "24-01", "2024-03..2024-01"])
def test_parse_months_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        ingest.parse_months([bad])


@responses.activate
def test_first_run_downloads_and_writes_manifest(tmp_path):
    mock_file(TRIP_URL, PAYLOAD)

    result = run(tmp_path, fake_clock())

    assert result == {"yellow_tripdata_2024-01.parquet": "downloaded"}
    landed = tmp_path / "yellow_tripdata" / "yellow_tripdata_2024-01.parquet"
    assert landed.read_bytes() == PAYLOAD
    entry = manifest_entry(tmp_path)
    assert entry["sha256"] == hashlib.sha256(PAYLOAD).hexdigest()
    assert entry["size_bytes"] == len(PAYLOAD)
    assert entry["etag"] == '"v1"'
    assert entry["ingested_at_utc"] == entry["last_checked_at_utc"]
    assert not list(tmp_path.rglob("*.part")), "temp files must not be left behind"
    # Uncompressed transfer keeps HEAD sizes and ETags comparable with the manifest.
    assert all(call.request.headers["Accept-Encoding"] == "identity" for call in responses.calls)


@responses.activate
def test_rerun_skips_unchanged_file_and_keeps_watermark(tmp_path):
    mock_file(TRIP_URL, PAYLOAD)
    clock = fake_clock()
    run(tmp_path, clock)
    first = manifest_entry(tmp_path)

    result = run(tmp_path, clock)

    assert result == {"yellow_tripdata_2024-01.parquet": "skipped"}
    assert get_calls(TRIP_URL) == 1, "an unchanged file must not be downloaded again"
    second = manifest_entry(tmp_path)
    assert second["ingested_at_utc"] == first["ingested_at_utc"]
    assert second["last_checked_at_utc"] > first["last_checked_at_utc"]


@responses.activate
def test_changed_remote_file_is_downloaded_and_bumps_watermark(tmp_path):
    clock = fake_clock()
    mock_file(TRIP_URL, PAYLOAD)
    run(tmp_path, clock)
    first = manifest_entry(tmp_path)

    responses.reset()
    republished = PAYLOAD + b"corrected rows"
    mock_file(TRIP_URL, republished, etag='"v2"')
    result = run(tmp_path, clock)

    assert result == {"yellow_tripdata_2024-01.parquet": "updated"}
    second = manifest_entry(tmp_path)
    assert second["sha256"] == hashlib.sha256(republished).hexdigest()
    assert second["ingested_at_utc"] > first["ingested_at_utc"]


@responses.activate
def test_force_with_identical_bytes_keeps_watermark(tmp_path):
    clock = fake_clock()
    mock_file(TRIP_URL, PAYLOAD)
    run(tmp_path, clock)
    first = manifest_entry(tmp_path)

    result = run(tmp_path, clock, force=True)

    assert result == {"yellow_tripdata_2024-01.parquet": "unchanged"}
    assert get_calls(TRIP_URL) == 2
    assert manifest_entry(tmp_path)["ingested_at_utc"] == first["ingested_at_utc"]


@responses.activate
def test_corrupted_local_file_is_replaced(tmp_path):
    clock = fake_clock()
    mock_file(TRIP_URL, PAYLOAD)
    run(tmp_path, clock)
    landed = tmp_path / "yellow_tripdata" / "yellow_tripdata_2024-01.parquet"
    landed.write_bytes(b"X" * len(PAYLOAD))  # same size, different bytes

    result = run(tmp_path, clock)

    assert result == {"yellow_tripdata_2024-01.parquet": "unchanged"}
    assert landed.read_bytes() == PAYLOAD


@responses.activate
@pytest.mark.parametrize("status", [403, 404])
def test_missing_month_raises_not_published(tmp_path, status):
    responses.add(responses.HEAD, TRIP_URL, status=status)

    with pytest.raises(ingest.FileNotPublishedError):
        run(tmp_path, fake_clock())
    assert not (tmp_path / "yellow_tripdata").exists()


@responses.activate
def test_truncated_download_leaves_nothing_behind(tmp_path):
    responses.add(responses.HEAD, TRIP_URL, headers={"Content-Length": str(len(PAYLOAD))})
    responses.add(
        responses.GET,
        TRIP_URL,
        body=PAYLOAD[:100],
        headers={"Content-Length": str(len(PAYLOAD))},
        auto_calculate_content_length=False,
    )

    with pytest.raises(ingest.DownloadError):
        run(tmp_path, fake_clock())
    assert not list((tmp_path / "yellow_tripdata").iterdir())
    assert not (tmp_path / ingest.MANIFEST_NAME).exists()


@responses.activate
def test_zone_lookup_is_landed_under_reference(tmp_path):
    mock_file(ZONE_URL, b"LocationID,Borough,Zone,service_zone\n1,EWR,Newark Airport,EWR\n")
    mock_file(TRIP_URL, PAYLOAD)

    result = ingest.ingest(["2024-01"], tmp_path, base_url=BASE, now=fake_clock(), session=ingest.make_session(0))

    assert result == {"taxi_zone_lookup.csv": "downloaded", "yellow_tripdata_2024-01.parquet": "downloaded"}
    assert (tmp_path / "reference" / "taxi_zone_lookup.csv").exists()


@responses.activate
def test_cli_returns_distinct_exit_code_when_not_published(tmp_path):
    responses.add(responses.HEAD, ZONE_URL, status=403)

    code = ingest.main(["--months", "2024-01", "--raw-dir", str(tmp_path), "--base-url", BASE])

    assert code == ingest.EXIT_NOT_PUBLISHED


def test_cli_rejects_bad_month(tmp_path):
    assert ingest.main(["--months", "2024-13", "--raw-dir", str(tmp_path)]) == ingest.EXIT_USAGE
