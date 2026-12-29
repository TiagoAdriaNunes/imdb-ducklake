"""Atomic, resumable acquisition of IMDb source archives."""

from __future__ import annotations

import gzip
import hashlib
import os
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from uuid import uuid4

import httpx
from loguru import logger

from imdb_ducklake.acquisition.manifest import (
    ManifestEntry,
    load_manifest,
    write_manifest,
)
from imdb_ducklake.datasets import DatasetSpec
from imdb_ducklake.exceptions import AcquisitionError

Clock = Callable[[], datetime]
Sleeper = Callable[[float], None]

_DEFAULT_WORKERS = 3


@dataclass(frozen=True, slots=True)
class VerifiedArtifact:
    """A local archive whose digest, gzip stream, and header were verified."""

    dataset: DatasetSpec
    path: Path
    manifest_entry: ManifestEntry


class _RetryableResponseError(Exception):
    pass


class _AcquisitionStoppedError(Exception):
    """Another archive failed or the user interrupted; never the error that gets reported."""


def load_verified_artifacts(
    datasets: Iterable[DatasetSpec],
    *,
    raw_dir: Path,
    manifest_path: Path,
    chunk_size: int = 1024 * 1024,
) -> tuple[VerifiedArtifact, ...]:
    """Revalidate retained archives and reconstruct their typed artifact values."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least one")
    manifest = load_manifest(manifest_path)

    def verify(dataset: DatasetSpec) -> VerifiedArtifact:
        entry = manifest.get(dataset.table_name)
        if entry is None:
            raise AcquisitionError(f"Manifest has no verified entry for {dataset.file_name}")
        path = raw_dir / dataset.file_name
        row_count = _verify_retained_artifact(dataset, path, entry, chunk_size=chunk_size)
        return VerifiedArtifact(dataset, path, replace(entry, row_count=row_count))

    with ThreadPoolExecutor(_DEFAULT_WORKERS, thread_name_prefix="verify") as executor:
        artifacts = tuple(executor.map(verify, datasets))
    updated = manifest
    for artifact in artifacts:
        updated = updated.upsert(artifact.manifest_entry)
    if updated != manifest:
        write_manifest(manifest_path, updated)
    return artifacts


class Downloader:
    """Download and validate source archives without mutating good files in place."""

    def __init__(
        self,
        client: httpx.Client,
        *,
        attempts: int = 3,
        workers: int = _DEFAULT_WORKERS,
        chunk_size: int = 1024 * 1024,
        clock: Clock | None = None,
        sleeper: Sleeper = time.sleep,
    ) -> None:
        if attempts < 1:
            raise ValueError("attempts must be at least one")
        if workers < 1:
            raise ValueError("workers must be at least one")
        if chunk_size < 1:
            raise ValueError("chunk_size must be at least one")
        self._client = client
        self._attempts = attempts
        self._workers = workers
        self._chunk_size = chunk_size
        self._clock = clock or (lambda: datetime.now(UTC))
        self._sleeper = sleeper

    def download_all(
        self,
        datasets: Iterable[DatasetSpec],
        *,
        raw_dir: Path,
        manifest_path: Path,
        force: bool = False,
        refresh: bool = False,
        batch_id: str | None = None,
    ) -> tuple[VerifiedArtifact, ...]:
        """Acquire datasets in parallel and persist progress after each verified archive.

        ``refresh`` re-downloads only archives IMDb has replaced; ``force`` re-downloads all.
        """
        raw_dir.mkdir(parents=True, exist_ok=True)
        manifest = load_manifest(manifest_path)
        acquisition_batch_id = batch_id or uuid4().hex
        ordered = tuple(datasets)
        acquired: dict[str, VerifiedArtifact] = {}
        first_error: BaseException | None = None
        # Set on the first failure or Ctrl-C: running downloads stop and keep their .part to resume.
        stop = threading.Event()

        with ThreadPoolExecutor(self._workers, thread_name_prefix="acquire") as executor:
            futures = {
                executor.submit(
                    self._acquire,
                    dataset,
                    target=raw_dir / dataset.file_name,
                    current_entry=manifest.get(dataset.table_name),
                    batch_id=acquisition_batch_id,
                    force=force,
                    refresh=refresh,
                    stop=stop,
                ): dataset
                for dataset in ordered
            }
            try:
                for future in as_completed(futures):
                    if future.cancelled():
                        continue
                    error = future.exception()
                    if error is not None:
                        if first_error is None:
                            first_error = error
                            stop.set()
                            executor.shutdown(wait=False, cancel_futures=True)
                        continue
                    # Only this thread touches the manifest.
                    dataset = futures[future]
                    entry, reused = future.result()
                    if entry != manifest.get(dataset.table_name):
                        manifest = manifest.upsert(entry)
                        write_manifest(manifest_path, manifest)
                    acquired[dataset.table_name] = VerifiedArtifact(
                        dataset, raw_dir / dataset.file_name, entry
                    )
                    logger.info(
                        "Dataset acquired",
                        event_code="dataset_acquired",
                        stage="acquisition",
                        status="completed",
                        dataset=dataset.table_name,
                        file_name=dataset.file_name,
                        bytes=entry.size_bytes,
                        reused=reused,
                    )
            except BaseException:
                stop.set()
                executor.shutdown(wait=False, cancel_futures=True)
                raise
        if first_error is not None:
            raise first_error
        return tuple(acquired[dataset.table_name] for dataset in ordered)

    def _acquire(
        self,
        dataset: DatasetSpec,
        *,
        target: Path,
        current_entry: ManifestEntry | None,
        batch_id: str,
        force: bool,
        refresh: bool,
        stop: threading.Event,
    ) -> tuple[ManifestEntry, bool]:
        """Return the verified entry and whether the local archive was reused."""
        reusable = (
            self._reusable_entry(dataset, target, current_entry)
            if not force and current_entry is not None
            else None
        )
        if reusable is not None and not refresh:
            return reusable, True
        entry = self._download_with_retries(
            dataset, target=target, batch_id=batch_id, reusable=reusable, stop=stop
        )
        return entry, entry is reusable

    def _reusable_entry(
        self,
        dataset: DatasetSpec,
        target: Path,
        entry: ManifestEntry,
    ) -> ManifestEntry | None:
        try:
            row_count = _verify_retained_artifact(
                dataset,
                target,
                entry,
                chunk_size=self._chunk_size,
            )
        except AcquisitionError:
            return None
        return replace(entry, row_count=row_count)

    def _download_with_retries(
        self,
        dataset: DatasetSpec,
        *,
        target: Path,
        batch_id: str,
        reusable: ManifestEntry | None,
        stop: threading.Event,
    ) -> ManifestEntry:
        last_error: Exception | None = None
        for attempt in range(1, self._attempts + 1):
            if stop.is_set():
                raise _AcquisitionStoppedError(dataset.file_name)
            try:
                return self._download_once(
                    dataset, target=target, batch_id=batch_id, reusable=reusable, stop=stop
                )
            except (httpx.TransportError, _RetryableResponseError) as error:
                last_error = error
                if attempt < self._attempts:
                    delay = 0.5 * (2 ** (attempt - 1))
                    logger.warning(
                        "Retrying dataset download",
                        event_code="acquisition_retry",
                        stage="acquisition",
                        status="retrying",
                        dataset=dataset.table_name,
                        attempt=attempt,
                        attempts=self._attempts,
                        delay_seconds=delay,
                        error_type=type(error).__name__,
                    )
                    self._sleeper(delay)
        logger.error(
            "Dataset download retries exhausted",
            event_code="acquisition_retry_exhausted",
            stage="acquisition",
            status="failed",
            dataset=dataset.table_name,
            attempts=self._attempts,
            error_type=type(last_error).__name__ if last_error else None,
        )
        raise AcquisitionError(
            f"Could not download {dataset.file_name} after {self._attempts} attempts"
        ) from last_error

    def _download_once(
        self,
        dataset: DatasetSpec,
        *,
        target: Path,
        batch_id: str,
        reusable: ManifestEntry | None,
        stop: threading.Event,
    ) -> ManifestEntry:
        temporary = target.with_name(f"{target.name}.part")
        resume_offset = temporary.stat().st_size if temporary.exists() else 0
        request_headers = {"Range": f"bytes={resume_offset}-"} if resume_offset else {}
        if reusable is not None and reusable.etag:
            request_headers["If-None-Match"] = reusable.etag
        digest = hashlib.sha256()
        size_bytes = resume_offset
        response_bytes = 0
        resumed = False
        expected_total: int | None = None
        try:
            with self._client.stream("GET", dataset.url, headers=request_headers) as response:
                if response.status_code in {408, 425, 429} or response.status_code >= 500:
                    raise _RetryableResponseError(
                        f"{dataset.url} returned HTTP {response.status_code}"
                    )
                if reusable is not None and (
                    response.status_code == 304
                    or (
                        response.status_code in {200, 206}
                        and _is_older(response.headers.get("last-modified"), reusable.last_modified)
                    )
                ):
                    return reusable
                if resume_offset and response.status_code == 416:
                    temporary.unlink(missing_ok=True)
                    raise _RetryableResponseError(
                        f"Server rejected the partial download for {dataset.file_name}"
                    )
                try:
                    response.raise_for_status()
                except httpx.HTTPStatusError as error:
                    temporary.unlink(missing_ok=True)
                    raise AcquisitionError(
                        f"{dataset.url} returned HTTP {response.status_code}"
                    ) from error

                if resume_offset and response.status_code == 206:
                    try:
                        expected_total = _validate_content_range(
                            response.headers.get("content-range"),
                            expected_start=resume_offset,
                            dataset=dataset,
                        )
                    except AcquisitionError:
                        temporary.unlink(missing_ok=True)
                        raise
                    resumed = True
                    size_bytes = 0
                    with temporary.open("rb") as existing:
                        while chunk := existing.read(self._chunk_size):
                            digest.update(chunk)
                            size_bytes += len(chunk)
                    output_mode = "ab"
                elif response.status_code == 200:
                    size_bytes = 0
                    output_mode = "wb"
                else:
                    temporary.unlink(missing_ok=True)
                    raise AcquisitionError(
                        f"Unexpected HTTP {response.status_code} while downloading "
                        f"{dataset.file_name}"
                    )

                with temporary.open(output_mode) as output:
                    for chunk in response.iter_raw(chunk_size=self._chunk_size):
                        if stop.is_set():
                            raise _AcquisitionStoppedError(dataset.file_name)
                        output.write(chunk)
                        digest.update(chunk)
                        size_bytes += len(chunk)
                        response_bytes += len(chunk)
                    output.flush()
                    os.fsync(output.fileno())

                content_length = response.headers.get("content-length")
                if (
                    content_length is not None
                    and content_length.isdigit()
                    and response_bytes != int(content_length)
                ):
                    raise _RetryableResponseError(
                        f"Incomplete download for {dataset.file_name}: "
                        f"expected {content_length} response bytes, received {response_bytes}"
                    )
                if expected_total is not None and size_bytes != expected_total:
                    raise _RetryableResponseError(
                        f"Incomplete resumed download for {dataset.file_name}: "
                        f"expected {expected_total} total bytes, received {size_bytes}"
                    )

                try:
                    row_count = _validate_archive(temporary, dataset)
                except AcquisitionError as error:
                    temporary.unlink(missing_ok=True)
                    if resumed:
                        raise _RetryableResponseError(
                            f"Resumed archive for {dataset.file_name} was invalid"
                        ) from error
                    raise
                os.replace(temporary, target)
                return ManifestEntry(
                    dataset=dataset.name,
                    file_name=dataset.file_name,
                    table_name=dataset.table_name,
                    url=dataset.url,
                    size_bytes=size_bytes,
                    sha256=digest.hexdigest(),
                    downloaded_at=self._clock().astimezone(UTC).isoformat(),
                    batch_id=batch_id,
                    row_count=row_count,
                    etag=response.headers.get("etag"),
                    last_modified=response.headers.get("last-modified"),
                    content_type=response.headers.get("content-type"),
                )
        except OSError as error:
            raise AcquisitionError(f"Could not store {dataset.file_name} at {target}") from error


def _is_older(served: str | None, local: str | None) -> bool:
    """Whether IMDb's CDN served an earlier export than the local copy; its caches can lag a day."""
    if served is None or local is None:
        return False
    try:
        return parsedate_to_datetime(served) < parsedate_to_datetime(local)
    except (TypeError, ValueError):
        return False


def _validate_content_range(
    value: str | None,
    *,
    expected_start: int,
    dataset: DatasetSpec,
) -> int | None:
    try:
        unit, range_and_total = (value or "").split(" ", maxsplit=1)
        byte_range, total_value = range_and_total.split("/", maxsplit=1)
        start_value, end_value = byte_range.split("-", maxsplit=1)
        start = int(start_value)
        end = int(end_value)
        total = None if total_value == "*" else int(total_value)
    except (ValueError, TypeError) as error:
        raise AcquisitionError(
            f"Invalid Content-Range for {dataset.file_name}: {value!r}"
        ) from error
    if (
        unit != "bytes"
        or start != expected_start
        or end < start
        or (total is not None and (end >= total or total <= expected_start))
    ):
        raise AcquisitionError(f"Invalid Content-Range for {dataset.file_name}: {value!r}")
    return total


def _hash_file(path: Path, chunk_size: int) -> tuple[int, str]:
    digest = hashlib.sha256()
    size_bytes = 0
    try:
        with path.open("rb") as source:
            while chunk := source.read(chunk_size):
                digest.update(chunk)
                size_bytes += len(chunk)
    except OSError as error:
        raise AcquisitionError(f"Could not read source archive {path}") from error
    return size_bytes, digest.hexdigest()


def _verify_retained_artifact(
    dataset: DatasetSpec,
    path: Path,
    entry: ManifestEntry,
    *,
    chunk_size: int,
) -> int:
    if (
        entry.dataset != dataset.name
        or entry.file_name != dataset.file_name
        or entry.table_name != dataset.table_name
        or entry.url != dataset.url
    ):
        raise AcquisitionError(f"Manifest metadata does not match {dataset.file_name}")
    if not path.is_file():
        raise AcquisitionError(f"Verified source archive does not exist: {path}")
    size_bytes, sha256 = _hash_file(path, chunk_size)
    if size_bytes != entry.size_bytes or sha256 != entry.sha256:
        raise AcquisitionError(f"Checksum does not match manifest for {dataset.file_name}")
    # Byte-identical to the archive fully validated at download: re-check only the header and
    # reuse its row count. Legacy entries without one still get the full pass.
    return _validate_archive(path, dataset, known_row_count=entry.row_count)


def _validate_archive(
    path: Path,
    dataset: DatasetSpec,
    *,
    known_row_count: int | None = None,
) -> int:
    """Check the header, then the whole gzip stream and row count unless already known."""
    try:
        with gzip.open(path, "rb") as source:
            header_bytes = source.readline()
            actual_header = tuple(header_bytes.rstrip(b"\r\n").decode("utf-8").split("\t"))
            if actual_header != dataset.headers:
                raise AcquisitionError(
                    f"Header mismatch for {dataset.file_name}: "
                    f"expected {dataset.headers!r}, received {actual_header!r}"
                )
            if known_row_count is not None:
                return known_row_count
            row_count = 0
            has_data = False
            last_byte = b""
            while chunk := source.read(1024 * 1024):
                has_data = True
                row_count += chunk.count(b"\n")
                last_byte = chunk[-1:]
            if has_data and last_byte != b"\n":
                row_count += 1
            return row_count
    except AcquisitionError:
        raise
    except (gzip.BadGzipFile, EOFError, OSError, UnicodeError) as error:
        raise AcquisitionError(f"Invalid gzip archive for {dataset.file_name}") from error
