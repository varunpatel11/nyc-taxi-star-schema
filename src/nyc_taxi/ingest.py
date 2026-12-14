"""Download NYC TLC yellow taxi trip files and the taxi zone lookup into a raw landing directory.

The landing directory is the contract between ingestion and dbt:

    <raw_dir>/yellow_tripdata/yellow_tripdata_YYYY-MM.parquet
    <raw_dir>/reference/taxi_zone_lookup.csv
    <raw_dir>/_manifest.json

Re-running is idempotent. A file is skipped when the remote size and ETag match the
manifest and the local file still hashes to the recorded sha256. When a file is
downloaded again (``--force`` or a remote change) but its bytes are identical, the
original ``ingested_at_utc`` is kept, so dbt does not reprocess it. ``ingested_at_utc``
only moves when new content lands; dbt uses it as the incremental watermark.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sys
import tempfile
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DEFAULT_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
MANIFEST_NAME = "_manifest.json"
TRIP_DATASET = "yellow_tripdata"
ZONE_DATASET = "taxi_zone_lookup"
CHUNK_SIZE = 1 << 20  # 1 MiB
MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_NOT_PUBLISHED = 3

log = logging.getLogger("nyc_taxi.ingest")


class FileNotPublishedError(RuntimeError):
    """The remote object does not exist (yet). TLC publishes each month about two months late."""


class DownloadError(RuntimeError):
    """The download was incomplete or inconsistent; nothing was written."""


@dataclass(frozen=True)
class RemoteFile:
    dataset: str
    url: str
    relative_path: str

    @property
    def name(self) -> str:
        return Path(self.relative_path).name


@dataclass
class ManifestEntry:
    name: str
    dataset: str
    url: str
    relative_path: str
    size_bytes: int
    sha256: str
    etag: str | None
    last_modified: str | None
    ingested_at_utc: str
    last_checked_at_utc: str


def utc_now() -> str:
    """UTC timestamp without offset, so DuckDB can cast it straight to TIMESTAMP."""
    return datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")


def parse_months(values: Iterable[str]) -> list[str]:
    """Expand ``2024-01`` and ``2024-01..2024-03`` into a sorted, de-duplicated month list."""
    months: set[str] = set()
    for value in values:
        start, sep, end = value.partition("..")
        if not sep:
            end = start
        for part in (start, end):
            if not MONTH_RE.match(part):
                raise ValueError(f"invalid month {part!r}; expected YYYY-MM")
        if start > end:
            raise ValueError(f"invalid range {value!r}; start is after end")
        year, month = int(start[:4]), int(start[5:])
        while f"{year:04d}-{month:02d}" <= end:
            months.add(f"{year:04d}-{month:02d}")
            year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return sorted(months)


def trip_file(month: str, base_url: str = DEFAULT_BASE_URL) -> RemoteFile:
    name = f"{TRIP_DATASET}_{month}.parquet"
    return RemoteFile(TRIP_DATASET, f"{base_url.rstrip('/')}/trip-data/{name}", f"{TRIP_DATASET}/{name}")


def zone_file(base_url: str = DEFAULT_BASE_URL) -> RemoteFile:
    return RemoteFile(
        ZONE_DATASET,
        f"{base_url.rstrip('/')}/misc/taxi_zone_lookup.csv",
        "reference/taxi_zone_lookup.csv",
    )


def make_session(retries: int = 3) -> requests.Session:
    retry = Retry(
        total=retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"HEAD", "GET"}),
    )
    session = requests.Session()
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "nyc-taxi-star-schema-ingest/0.1"
    # Ask for the raw bytes. With gzip allowed, CloudFront compresses the zone CSV and answers
    # HEAD with a weak ETag and the compressed length, which never matches the manifest, so
    # the file would be downloaded again on every run.
    session.headers["Accept-Encoding"] = "identity"
    return session


def load_manifest(raw_dir: Path) -> dict[str, ManifestEntry]:
    path = raw_dir / MANIFEST_NAME
    if not path.exists():
        return {}
    rows = json.loads(path.read_text(encoding="utf-8"))
    return {row["name"]: ManifestEntry(**row) for row in rows}


def write_manifest(raw_dir: Path, manifest: dict[str, ManifestEntry]) -> None:
    """Write the manifest atomically: a crash leaves the previous version intact."""
    rows = [asdict(manifest[name]) for name in sorted(manifest)]
    raw_dir.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=raw_dir, prefix=".manifest-", suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(rows, fh, indent=2)
        fh.write("\n")
    os.replace(tmp, raw_dir / MANIFEST_NAME)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _head(session: requests.Session, url: str, timeout: float) -> tuple[int | None, str | None, str | None]:
    resp = session.head(url, timeout=timeout, allow_redirects=True)
    # CloudFront in front of S3 answers 403 (not 404) for objects that do not exist.
    if resp.status_code in (403, 404):
        raise FileNotPublishedError(f"{url} returned HTTP {resp.status_code}")
    resp.raise_for_status()
    length = resp.headers.get("Content-Length")
    return (
        int(length) if length is not None else None,
        resp.headers.get("ETag"),
        resp.headers.get("Last-Modified"),
    )


def _download(session: requests.Session, url: str, dest_dir: Path, timeout: float) -> tuple[Path, int, str]:
    """Stream ``url`` into a temp file in ``dest_dir``. Returns (temp_path, size, sha256)."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=dest_dir, prefix=".download-", suffix=".part")
    tmp = Path(tmp_name)
    digest = hashlib.sha256()
    size = 0
    try:
        with os.fdopen(fd, "wb") as fh, session.get(url, stream=True, timeout=timeout) as resp:
            if resp.status_code in (403, 404):
                raise FileNotPublishedError(f"{url} returned HTTP {resp.status_code}")
            resp.raise_for_status()
            expected = resp.headers.get("Content-Length")
            for chunk in resp.iter_content(CHUNK_SIZE):
                fh.write(chunk)
                digest.update(chunk)
                size += len(chunk)
            if expected is not None and int(expected) != size:
                raise DownloadError(f"{url}: expected {expected} bytes, received {size}")
    except requests.exceptions.ChunkedEncodingError as exc:  # connection dropped mid-body
        tmp.unlink(missing_ok=True)
        raise DownloadError(f"{url}: incomplete download ({exc})") from exc
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return tmp, size, digest.hexdigest()


def fetch(
    session: requests.Session,
    remote: RemoteFile,
    raw_dir: Path,
    manifest: dict[str, ManifestEntry],
    *,
    force: bool = False,
    now: Callable[[], str] = utc_now,
    timeout: float = 60.0,
) -> str:
    """Bring one remote file into the landing dir. Returns the action taken.

    Actions: ``skipped`` (nothing downloaded), ``unchanged`` (downloaded, identical bytes),
    ``downloaded`` (first time), ``updated`` (content changed).
    """
    local = raw_dir / remote.relative_path
    entry = manifest.get(remote.name)
    checked_at = now()
    remote_size, etag, last_modified = _head(session, remote.url, timeout)

    if (
        not force
        and entry is not None
        and local.exists()
        and local.stat().st_size == entry.size_bytes
        and remote_size == entry.size_bytes
        and (etag is None or entry.etag is None or etag == entry.etag)
    ):
        if sha256_file(local) == entry.sha256:
            entry.last_checked_at_utc = checked_at
            return "skipped"
        log.warning("%s: local file does not match manifest checksum; downloading again", remote.name)

    tmp, size, sha = _download(session, remote.url, local.parent, timeout)
    if entry is not None and entry.sha256 == sha:
        action = "unchanged"
        ingested_at = entry.ingested_at_utc
    else:
        action = "updated" if entry is not None else "downloaded"
        ingested_at = checked_at
    tmp.chmod(0o644)  # mkstemp creates 0600; landed files are meant to be shared read-only
    os.replace(tmp, local)
    manifest[remote.name] = ManifestEntry(
        name=remote.name,
        dataset=remote.dataset,
        url=remote.url,
        relative_path=remote.relative_path,
        size_bytes=size,
        sha256=sha,
        etag=etag,
        last_modified=last_modified,
        ingested_at_utc=ingested_at,
        last_checked_at_utc=checked_at,
    )
    return action


def ingest(
    months: list[str],
    raw_dir: Path,
    *,
    base_url: str = DEFAULT_BASE_URL,
    include_zones: bool = True,
    force: bool = False,
    session: requests.Session | None = None,
    now: Callable[[], str] = utc_now,
) -> dict[str, str]:
    """Ingest the given months (and the zone lookup). Returns {file name: action}.

    The manifest is written after every file, so a failure part way keeps earlier work.
    """
    session = session or make_session()
    manifest = load_manifest(raw_dir)
    remotes = [zone_file(base_url)] if include_zones else []
    remotes += [trip_file(month, base_url) for month in months]
    results: dict[str, str] = {}
    for remote in remotes:
        action = fetch(session, remote, raw_dir, manifest, force=force, now=now)
        write_manifest(raw_dir, manifest)
        results[remote.name] = action
        log.info("%-40s %s", remote.name, action)
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="nyc-taxi-ingest", description=__doc__.splitlines()[0])
    parser.add_argument(
        "--months",
        nargs="+",
        required=True,
        help="months as YYYY-MM or ranges YYYY-MM..YYYY-MM",
    )
    parser.add_argument("--raw-dir", type=Path, default=Path(os.environ.get("NYC_TAXI_RAW_DIR", "data/raw")))
    parser.add_argument("--base-url", default=os.environ.get("NYC_TAXI_BASE_URL", DEFAULT_BASE_URL))
    parser.add_argument("--force", action="store_true", help="download even if the manifest says unchanged")
    parser.add_argument("--skip-zones", action="store_true", help="do not fetch the zone lookup")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args(argv)
    try:
        months = parse_months(args.months)
    except ValueError as exc:
        log.error("%s", exc)
        return EXIT_USAGE
    try:
        results = ingest(
            months,
            args.raw_dir,
            base_url=args.base_url,
            include_zones=not args.skip_zones,
            force=args.force,
        )
    except FileNotPublishedError as exc:
        log.error("not published yet: %s", exc)
        return EXIT_NOT_PUBLISHED
    print(json.dumps(results, sort_keys=True))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
