"""End-to-end application use case for building and promoting a lakehouse."""

from __future__ import annotations

import time
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from dlt.common.runtime.collector_base import Collector
from loguru import logger

if TYPE_CHECKING:
    from loguru import Logger

from imdb_ducklake.acquisition.downloader import Downloader, VerifiedArtifact
from imdb_ducklake.config import Settings
from imdb_ducklake.datasets import DATASETS
from imdb_ducklake.exceptions import LifecycleError
from imdb_ducklake.ingestion.pipeline import IngestionResult, ingest_snapshot
from imdb_ducklake.ingestion.progress import StructuredLogCollector
from imdb_ducklake.lakehouse.catalog import CatalogTarget
from imdb_ducklake.lakehouse.lifecycle import (
    BuildLock,
    BuildPaths,
    PromotedBuild,
    SpaceBudget,
    checkpoint_catalog_target,
    checkpoint_lakehouse,
    cleanup_build,
    clear_scratch,
    ensure_free_space,
    initialize_build,
    promote_build,
    prune_obsolete_builds,
    recover_interrupted_promotion,
    seed_raw_storage,
)
from imdb_ducklake.lakehouse.validation import ValidationResult, validate_build
from imdb_ducklake.transformation.dbt_runner import DbtRunResult, run_dbt

_DEFAULT_RESERVE_BYTES = 1024**3
_DEFAULT_TEMPORARY_SIZE_FACTOR = 4


@dataclass(frozen=True, slots=True)
class BuildResult:
    """Stable summary of a fully validated and promoted lakehouse build."""

    artifacts: tuple[VerifiedArtifact, ...]
    ingestion: IngestionResult
    transformation: DbtRunResult
    validation: ValidationResult
    promoted: PromotedBuild

    @property
    def build_id(self) -> str:
        return self.promoted.build_id


def build_lakehouse(
    *,
    settings: Settings,
    downloader: Downloader,
    dbt_executable: str,
    python_executable: str,
    environment: Mapping[str, str],
    force_download: bool = False,
    refresh_download: bool = False,
    show_progress: bool = True,
    progress_factory: Callable[[str], Collector] | None = None,
    reserve_bytes: int = _DEFAULT_RESERVE_BYTES,
    temporary_size_factor: int = _DEFAULT_TEMPORARY_SIZE_FACTOR,
) -> BuildResult:
    """Acquire, ingest, transform, validate, and publish one snapshot."""
    if reserve_bytes < 0:
        raise ValueError("reserve_bytes must be non-negative")
    if temporary_size_factor < 1:
        raise ValueError("temporary_size_factor must be at least one")

    started = time.monotonic()
    paths = BuildPaths.create(settings.lakehouse_dir)
    catalog_target = (
        CatalogTarget(settings.catalog_url, paths.storage_dir)
        if settings.catalog_url is not None
        else None
    )
    build_logger = logger.bind(build_id=paths.build_id)
    lock_path = settings.lakehouse_dir / ".build.lock"
    build_logger.info(
        "Waiting for build lock",
        event_code="build_lock_waiting",
        stage="lifecycle",
        status="waiting",
        path=str(lock_path),
    )
    with BuildLock(lock_path), _scratch_cleared(settings, build_logger):
        build_logger.info(
            "Build lock acquired",
            event_code="build_lock_acquired",
            stage="lifecycle",
            status="completed",
        )
        recover_interrupted_promotion(settings.lakehouse_dir)
        existing_raw_bytes = _directory_size(settings.raw_dir)
        # Archives may be re-downloaded next to the old ones.
        _check_space(
            settings,
            download_bytes=existing_raw_bytes,
            raw_bytes=existing_raw_bytes,
            reserve_bytes=reserve_bytes,
            temporary_size_factor=temporary_size_factor,
            log=build_logger,
        )

        build_logger.info(
            "Acquisition started",
            event_code="acquisition_started",
            stage="acquisition",
            status="started",
            force=force_download,
            refresh=refresh_download,
        )
        artifacts = downloader.download_all(
            DATASETS,
            raw_dir=settings.raw_dir,
            manifest_path=settings.manifest_path,
            force=force_download,
            refresh=refresh_download,
        )
        raw_bytes = sum(artifact.manifest_entry.size_bytes for artifact in artifacts)
        build_logger.info(
            "Acquisition completed",
            event_code="acquisition_completed",
            stage="acquisition",
            status="completed",
            files=len(artifacts),
            bytes=raw_bytes,
        )

        _check_space(
            settings,
            download_bytes=0,
            raw_bytes=raw_bytes,
            reserve_bytes=reserve_bytes,
            temporary_size_factor=temporary_size_factor,
            log=build_logger,
        )
        # Not in PostgreSQL mode: an unpromoted build may hold the catalog's live files (ADR
        # 0012). Those builds are pruned after promotion instead.
        if catalog_target is None:
            removed = prune_obsolete_builds(settings.lakehouse_dir, keep_retired=1)
            if removed:
                build_logger.info(
                    "Obsolete builds pruned",
                    event_code="obsolete_builds_pruned",
                    stage="lifecycle",
                    status="completed",
                    count=len(removed),
                )

        initialize_build(paths)
        if catalog_target is not None:
            seed_raw_storage(paths, settings.current_dir / "storage")
            build_logger.info(
                "Raw storage seeded from promoted build",
                event_code="raw_storage_seeded",
                stage="ingestion",
                status="completed",
            )
        build_logger.info(
            "Ingestion started",
            event_code="ingestion_started",
            stage="ingestion",
            status="started",
        )
        try:
            ingestion = ingest_snapshot(
                artifacts,
                build_paths=paths,
                pipelines_dir=settings.dlt_pipelines_dir,
                progress=(
                    progress_factory(paths.build_id)
                    if show_progress and progress_factory is not None
                    else StructuredLogCollector(
                        build_id=paths.build_id,
                        log_period=settings.progress_interval_seconds,
                    )
                    if show_progress
                    else None
                ),
                catalog_target=catalog_target,
                workers=settings.ingest_workers,
            )
        except BaseException:
            # An incomplete or failed raw load cannot be safely resumed, so this is the one
            # stage that still discards the build workspace on failure.
            cleanup_build(paths)
            raise

        # From here on, ingestion has already produced a valid raw build. A later failure
        # (dbt/validate/promote) must not delete it: retrying acquisition and ingestion just to
        # re-test a dbt fix can cost several minutes for no reason when the raw archives never
        # changed. Leave the build staged under data/ducklake/builds/ so `make transform` or
        # `make promote --build-id ...` can resume it directly.
        try:
            build_logger.info(
                "dbt build started",
                event_code="dbt_build_started",
                stage="dbt",
                status="started",
            )
            transformation = run_dbt(
                ("build",),
                build_paths=paths,
                project_dir=settings.dbt_project_dir,
                profiles_dir=settings.dbt_project_dir,
                controller_path=settings.dbt_state_dir / f"{paths.build_id}.duckdb",
                executable=dbt_executable,
                environment=environment,
                catalog_target=catalog_target,
            )
            build_logger.info(
                "dbt build completed",
                event_code="dbt_build_completed",
                stage="dbt",
                status="completed",
            )

            build_logger.info(
                "Validation started",
                event_code="validation_started",
                stage="validation",
                status="started",
            )
            validation = validate_build(
                paths,
                executable=python_executable,
                environment=environment,
                working_directory=settings.repository_root,
                catalog_target=catalog_target,
            )
            build_logger.info(
                "Validation completed",
                event_code="validation_completed",
                stage="validation",
                status="completed",
                relation_count=validation.relation_count,
                mart_count=len(validation.mart_row_counts),
                mart_row_counts=validation.mart_row_counts,
            )

            build_logger.info(
                "Promotion started",
                event_code="promotion_started",
                stage="promotion",
                status="started",
            )
            promoted = promote_build(paths, require_catalog_file=catalog_target is None)
            build_logger.info(
                "Promotion completed",
                event_code="promotion_completed",
                stage="promotion",
                status="completed",
                current=str(promoted.current_dir),
            )

            if catalog_target is None:
                checkpoint_lakehouse(promoted.catalog_path, promoted.storage_dir)
            else:
                checkpoint_catalog_target(
                    CatalogTarget(
                        catalog_target.url, promoted.storage_dir, catalog_target.metadata_schema
                    )
                )
            build_logger.info(
                "Checkpoint completed",
                event_code="checkpoint_completed",
                stage="checkpoint",
                status="completed",
            )
        except BaseException:
            # A later failure must not discard the already-ingested raw build: retrying
            # acquisition and ingestion just to re-test a dbt fix wastes real time when the raw
            # archives never changed. Every build - local or PostgreSQL-backed - stages into its
            # own builds/<id>/, untouched by anything else, so leaving it in place on failure is
            # safe in both modes; nothing reads it until a later promotion succeeds.
            build_logger.error(
                "Build stage failed after ingestion; raw build preserved for retry",
                event_code="post_ingestion_stage_failed",
                stage="build",
                status="failed",
                build_id=paths.build_id,
                catalog=(
                    catalog_target.safe_identity
                    if catalog_target is not None
                    else str(paths.catalog_path)
                ),
            )
            raise

        if catalog_target is not None:
            _prune_after_shared_catalog_build(settings, build_logger)

    build_logger.info(
        "Lakehouse build completed",
        event_code="lakehouse_build_completed",
        stage="build",
        status="completed",
        elapsed_seconds=round(time.monotonic() - started, 2),
        current=str(promoted.current_dir),
    )
    return BuildResult(artifacts, ingestion, transformation, validation, promoted)


@contextmanager
def _scratch_cleared(settings: Settings, log: Logger) -> Generator[None]:
    """Clear scratch before the build (a killed build's leftovers) and after it, even on failure."""
    _clear_scratch(settings, log)
    try:
        yield
    finally:
        _clear_scratch(settings, log)


def _clear_scratch(settings: Settings, log: Logger) -> None:
    directories = (settings.dbt_state_dir, settings.dlt_pipelines_dir)
    try:
        freed_bytes = sum(_directory_size(directory) for directory in directories)
        removed = clear_scratch(*directories)
    except LifecycleError as error:
        log.warning(
            "Scratch could not be cleared",
            event_code="scratch_clear_failed",
            stage="lifecycle",
            status="failed",
            error=str(error),
        )
        return
    if removed:
        log.info(
            "Scratch cleared",
            event_code="scratch_cleared",
            stage="lifecycle",
            status="completed",
            count=len(removed),
            bytes=freed_bytes,
        )


def _prune_after_shared_catalog_build(settings: Settings, log: Logger) -> None:
    """Remove retired and unpromoted builds; safe once the checkpoint expired old snapshots."""
    try:
        removed = prune_obsolete_builds(settings.lakehouse_dir, keep_retired=0)
    except LifecycleError as error:
        log.warning(
            "Obsolete builds could not be pruned",
            event_code="obsolete_builds_prune_failed",
            stage="lifecycle",
            status="failed",
            error=str(error),
        )
        return
    if removed:
        log.info(
            "Obsolete builds pruned",
            event_code="obsolete_builds_pruned",
            stage="lifecycle",
            status="completed",
            count=len(removed),
        )


def _check_space(
    settings: Settings,
    *,
    download_bytes: int,
    raw_bytes: int,
    reserve_bytes: int,
    temporary_size_factor: int,
    log: Logger,
) -> None:
    # current/ only sizes the estimate; promotion renames it, so it needs no free space.
    current_bytes = _directory_size(settings.current_dir)
    estimated_temporary_bytes = max(raw_bytes * temporary_size_factor, current_bytes)
    # PostgreSQL builds seed raw from current/ and unpromoted builds (seed_raw_storage). Budgeted
    # as a copy, in case the filesystem can't hard-link.
    seed_bytes = (
        sum(_directory_size(path) for path in _seed_sources(settings))
        if settings.catalog_url is not None
        else 0
    )
    # Docker puts DuckDB spill in scratch_dir (data/.scratch), on data_dir's disk.
    spill_bytes = current_bytes if settings.scratch_dir is not None else 0
    budget = SpaceBudget(
        download_bytes=download_bytes,
        temporary_build_bytes=estimated_temporary_bytes,
        reserve_bytes=reserve_bytes,
        seed_bytes=seed_bytes,
        spill_bytes=spill_bytes,
    )
    free_bytes = ensure_free_space(settings.data_dir, budget)
    log.info(
        "Free-space check passed",
        event_code="free_space_gate_passed",
        stage="lifecycle",
        status="completed",
        required_bytes=budget.required_bytes,
        download_bytes=budget.download_bytes,
        seed_bytes=budget.seed_bytes,
        temporary_build_bytes=budget.temporary_build_bytes,
        spill_bytes=budget.spill_bytes,
        reserve_bytes=budget.reserve_bytes,
        available_bytes=free_bytes,
    )


def _seed_sources(settings: Settings) -> list[Path]:
    builds = settings.lakehouse_dir / "builds"
    staged = sorted(builds.iterdir()) if builds.is_dir() else []
    return [
        settings.current_dir / "storage" / "raw",
        *(path / "storage" / "raw" for path in staged),
    ]


def _directory_size(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())
    except OSError as error:
        raise LifecycleError(f"Could not measure disk usage for {path}") from error
