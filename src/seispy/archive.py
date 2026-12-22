"""Canonical waveform identity, archive paths, and directory consolidation.

Waveform headers are authoritative.  Directory names and filenames are derived
indexes and must never be used to infer a trace's identity.  The generic
directory utility :func:`consolidate_directories` works only with relative
filesystem paths and does not depend on waveform formats or seismic metadata.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
import re
from typing import Any, Iterable, Iterator, Literal

from obspy import UTCDateTime

from seispy._file_operations import (
    FileWriteTask as _WriteTask,
    check_artifact_file as _check_artifact_file,
    destination_state as _destination_state,
    IssueSampler as _IssueSampler,
    iter_thread_map,
    matches_existing_target,
    run_file_write_task,
    scan_file_tree,
)
from seispy.progress import progress_bar
from seispy.workflow import (
    BatchRun,
    BatchSummary,
    new_run_id,
)


def _start_day(starttime: Any) -> date:
    """Return one start time's calendar day without requiring obspy types."""
    day = getattr(starttime, "date", None)
    if isinstance(day, date):
        return day
    return date(int(starttime.year), 1, 1) + timedelta(days=int(starttime.julday) - 1)


def coverage_day(stats: Any) -> date:
    """Return the UTC day holding the plurality of a trace's samples.

    A contiguous, uniformly sampled trace belongs to the day it predominantly
    covers, so a few seconds of pre-roll before midnight (or post-roll after it)
    never detach the trace from its day of record. The plurality day equals the
    day of the trace's median sample. A trace with no samples or no usable
    sampling rate falls back to its start day.
    """
    npts = int(getattr(stats, "npts", 0) or 0)
    sampling_rate = float(getattr(stats, "sampling_rate", 0.0) or 0.0)
    if npts <= 0 or sampling_rate <= 0.0:
        return _start_day(stats.starttime)
    median = UTCDateTime(stats.starttime) + (npts // 2) / sampling_rate
    return median.date


def start_day_token(starttime: Any, archive_day: date) -> str:
    """Return a julian-day marker when the first sample precedes its archive day.

    The marker is empty when the first sample already falls on the archive day;
    otherwise it is a compact prefix such as 126T, so a file carrying archive day
    127 is not misread as starting on day 127.
    """
    start_day = _start_day(starttime)
    if start_day == archive_day:
        return ""
    return f"{start_day.timetuple().tm_yday:03d}T"


def _window_coverage_day(starttime: Any, endtime: Any) -> date:
    """Return the UTC day a contiguous coverage window predominantly spans."""
    start = UTCDateTime(starttime)
    end = UTCDateTime(endtime)
    if end <= start:
        return start.date
    return (start + (end - start) / 2).date


@dataclass(frozen=True)
class WaveformIdentity:
    """Header-derived identity for one waveform trace.

    archive_day is the UTC day the trace predominantly covers (see the
    coverage_day helper). It drives the day slot of every derived path, while
    starttime still supplies the exact first-sample token.
    """

    network: str
    station: str
    location: str
    channel: str
    starttime: Any
    archive_day: date | None = None
    endtime_exclusive: Any = None

    @classmethod
    def from_trace(cls, trace: Any) -> "WaveformIdentity":
        """Build an identity from a trace without consulting its filename."""
        stats = trace.stats
        return cls(
            str(stats.network),
            str(stats.station),
            str(stats.location),
            str(stats.channel),
            stats.starttime,
            coverage_day(stats),
            (stats.starttime + stats.npts / stats.sampling_rate)
            if getattr(stats, "npts", 0) and getattr(stats, "sampling_rate", 0)
            else None,
        )

    @property
    def year(self) -> int:
        return self.day.year

    @property
    def julday(self) -> int:
        return int(self.day.timetuple().tm_yday)

    @property
    def day(self) -> date:
        return self.archive_day or _start_day(self.starttime)

    @property
    def day_key(self) -> tuple[str, str, str, str, int, int]:
        return (
            self.network,
            self.station,
            self.location,
            self.channel,
            self.year,
            self.julday,
        )

    def sac_filename(self) -> str:
        prefix = (
            f"{self.network}.{self.station}.{self.location or '--'}.{self.channel}."
            f"{self.year}.{self.julday:03d}"
        )
        if self.endtime_exclusive is not None and _is_full_utc_day(
            self.starttime, self.endtime_exclusive
        ):
            return f"{prefix}.sac"
        return f"{prefix}.{_time_token(self.starttime, self.day)}.sac"

    def sac_path(self, root: str | Path) -> Path:
        return (
            Path(root)
            / self.network
            / self.station
            / str(self.year)
            / self.sac_filename()
        )

    def matches_sac_path(self, path: str | Path, root: str | Path) -> bool:
        return Path(path) == self.sac_path(root)


def stream_day_identity(stream: Iterable[Any]) -> tuple[str, str, int, int]:
    """Return the single station-day represented by a stream.

    All traces must start on the same UTC day and belong to the same network and
    station.  MiniSEED channel and location diversity is allowed.
    """
    traces = list(stream)
    if not traces:
        raise ValueError("waveform stream is empty")
    identities = [
        WaveformIdentity.from_trace(trace)
        for trace in traces
        if getattr(trace.stats, "npts", None) != 0
    ]
    if not identities:
        raise ValueError("waveform stream contains no samples")
    keys = {(item.network, item.station, item.year, item.julday) for item in identities}
    if len(keys) != 1:
        raise ValueError("waveform stream contains multiple stations or start days")
    return keys.pop()


def mseed_path(root: str | Path, stream: Iterable[Any]) -> Path:
    """Build a canonical daily MiniSEED path from stream headers."""
    network, station, year, julday = stream_day_identity(stream)
    filename = f"{network}.{station}.{year}.{julday:03d}.mseed"
    return Path(root) / network / station / str(year) / filename


def channel_mseed_path(
    root: str | Path,
    network: str,
    station: str,
    location: str,
    channel: str,
    starttime: Any,
    endtime: Any,
    *,
    archive_day: date | None = None,
    start_token: str | None = None,
) -> Path:
    """Build a self-describing path for one NSLC chunk.

    The filename retains the complete NSLC and archive day so it remains
    meaningful outside its archive directory. The julian-day field is the archive
    day the chunk predominantly covers; a partial-day chunk adds its first-sample
    clock as a stable slot identifier. start_token overrides that token (for
    example with a short HHMMSS); the precise sub-second token is used when it is
    omitted. When archive_day is omitted it is derived from the coverage window.
    Actual data coverage remains authoritative in the MiniSEED headers and is
    never claimed by the filename.
    """
    location = location or "--"
    day = archive_day or _window_coverage_day(starttime, endtime)
    julday = int(day.timetuple().tm_yday)
    prefix = f"{network}.{station}.{location}.{channel}.{day.year}.{julday:03d}"
    if _is_full_utc_day(starttime, endtime):
        filename = f"{prefix}.mseed"
    else:
        start = _time_token(starttime, day) if start_token is None else start_token
        filename = f"{prefix}.{start}.mseed"
    return Path(root) / network / station / str(day.year) / filename


def _is_full_utc_day(starttime: Any, endtime: Any) -> bool:
    start_day = date(int(starttime.year), 1, 1) + timedelta(
        days=int(starttime.julday) - 1
    )
    end_day = date(int(endtime.year), 1, 1) + timedelta(days=int(endtime.julday) - 1)
    return (
        starttime.strftime("%H%M%S") == "000000"
        and endtime.strftime("%H%M%S") == "000000"
        and _fractional_nanoseconds(starttime) == 0
        and _fractional_nanoseconds(endtime) == 0
        and end_day == start_day + timedelta(days=1)
    )


def _time_token(value: Any, archive_day: date | None = None) -> str:
    token = value.strftime("%H%M%S")
    if archive_day is not None:
        token = start_day_token(value, archive_day) + token
    nanoseconds = _fractional_nanoseconds(value)
    if nanoseconds:
        token += f".{nanoseconds:09d}".rstrip("0")
    return token


def _fractional_nanoseconds(value: Any) -> int:
    if hasattr(value, "ns"):
        return int(value.ns) % 1_000_000_000
    return int(getattr(value, "microsecond", 0)) * 1_000


def matches_mseed_path(
    path: str | Path, root: str | Path, stream: Iterable[Any]
) -> bool:
    """Validate standard daily or exact-channel MiniSEED paths."""
    traces = list(stream)
    network, station, year, julday = stream_day_identity(traces)
    candidate = Path(path)
    if candidate == mseed_path(root, traces):
        return True
    identities = [
        WaveformIdentity.from_trace(trace)
        for trace in traces
        if getattr(trace.stats, "npts", None) != 0
    ]
    stream_keys = {
        (item.network, item.station, item.location, item.channel) for item in identities
    }
    if len(stream_keys) != 1:
        return False
    _, _, location, channel = stream_keys.pop()
    directory = Path(root) / network / station / str(year)
    chunk_prefix = (
        f"{network}.{station}.{location or '--'}.{channel}.{year}.{julday:03d}"
    )
    partial_pattern = (
        rf"{re.escape(chunk_prefix)}\."
        rf"(?:\d{{6}}|\d{{3}}T\d{{6}})(?:\.\d{{1,9}})?\.mseed"
    )
    return (
        candidate.parent == directory
        and candidate.suffix.lower() == ".mseed"
        and (
            candidate.name == f"{chunk_prefix}.mseed"
            or re.fullmatch(partial_pattern, candidate.name) is not None
        )
    )


# Generic directory consolidation -------------------------------------------

_CONSOLIDATION_TASK = "consolidate-directories"


@dataclass(frozen=True)
class ConsolidateDirectoriesIssue:
    """One sampled source or destination failure from directory consolidation.

    Attributes:
        source: Source file associated with the failure.
        error: Readable diagnostic text, including the exception type.
        destination: Planned destination path, if one was assigned.
        reason_code: Stable category used by ``error_counts`` and logs.
    """

    source: Path
    error: str
    destination: Path | None = None
    reason_code: str = "consolidate_failed"


@dataclass(frozen=True)
class ConsolidateDirectoriesSummary(BatchSummary):
    """Summary of one generic relative-path directory consolidation run.

    Matched source files are the accounting unit, so ``total == matched_files
    == succeeded + skipped + failed``. ``succeeded`` includes writes and
    destinations already in the required state; ``unchanged`` is the subset
    that required no filesystem change. ``skipped`` covers candidates
    displaced by conflict priority and existing destinations preserved by
    ``on_conflict="skip"``. ``conflicts`` counts destination paths where a
    policy decision was needed, not the number of extra candidates.

    ``scanned_files`` counts regular file entries and file-level symlinks
    encountered before pattern filtering. ``unique_destinations`` is the
    number of distinct destination paths. ``error_counts`` counts all
    failures by reason while ``issue_samples`` retains at most
    ``max_error_samples`` in deterministic destination order.

    Paths are resolved absolute paths. ``source_dirs`` lists every
    deduplicated input root in input order; ``src_path`` is set only when
    there is one source root. Run artifacts follow the shared BatchRun
    layout below ``output_dir / "logs"``.
    """

    source_dir_count: int
    scanned_files: int
    matched_files: int
    unique_destinations: int
    total: int
    succeeded: int
    skipped: int
    failed: int
    symlinks_created: int
    files_copied: int
    unchanged: int
    conflicts: int
    error_counts: dict[str, int]
    issue_samples: tuple[ConsolidateDirectoriesIssue, ...]
    output_dir: Path
    source_dirs: tuple[Path, ...]
    mode: Literal["symlink", "copy"]
    pattern: str
    on_conflict: Literal["error", "skip", "overwrite"]

    @property
    def has_issues(self) -> bool:
        """Whether any matched source file failed."""
        return self.failed > 0


@dataclass(frozen=True)
class _SourceFile:
    source_path: Path
    relative: Path
    target: Path | None = None
    error: str | None = None


@dataclass(frozen=True)
class _TaskOutcome:
    task: _WriteTask
    succeeded: bool
    issue: ConsolidateDirectoriesIssue | None = None


@dataclass
class _ConsolidationCounts:
    succeeded: int = 0
    skipped: int = 0
    failed: int = 0
    symlinks_created: int = 0
    files_copied: int = 0
    unchanged: int = 0
    conflicts: int = 0


def _match_relative_pattern(relative: Path, pattern: str) -> bool:
    """Match a pathlib relative-path glob with the optional ``**/`` prefix."""
    candidate = pattern
    while candidate:
        if relative.match(candidate):
            return True
        if not candidate.startswith("**/"):
            return False
        candidate = candidate[3:]
    return False


def _scan_source_directory(
    source_root: Path, pattern: str
) -> tuple[list[_SourceFile], int]:
    """Scan files under one root without following directory symlinks."""
    found, scanned = scan_file_tree(
        source_root, lambda relative: _match_relative_pattern(relative, pattern)
    )
    return (
        [
            _SourceFile(item.path, item.relative, item.target, item.error)
            for item in found
        ],
        scanned,
    )


def _matches_existing(
    candidate: _SourceFile,
    destination: Path,
    state: str,
    mode: Literal["symlink", "copy"],
) -> bool:
    """Whether an existing destination already satisfies this candidate."""
    if candidate.target is None:
        return False
    return matches_existing_target(candidate.target, destination, state, mode)


def _check_candidate_structure(groups: dict[Path, list[_SourceFile]]) -> None:
    """Reject a source file that another source needs as a directory."""
    for relative in sorted(groups, key=lambda item: item.as_posix()):
        parent = relative.parent
        while parent != Path("."):
            if parent in groups:
                raise ValueError(
                    "structural conflict: "
                    f"{parent.as_posix()} is a file in one source and a directory "
                    f"needed by {relative.as_posix()} in another"
                )
            parent = parent.parent


def _normalize_source_directories(
    src_dirs: Iterable[str | Path],
) -> tuple[Path, ...]:
    """Resolve, validate, and deduplicate explicit source roots in order."""
    if isinstance(src_dirs, (str, bytes, os.PathLike)):
        raise TypeError(
            "src_dirs must be an iterable of directory paths, not a single path"
        )
    try:
        items = list(src_dirs)
    except TypeError as exc:
        raise TypeError("src_dirs must be an iterable of directory paths") from exc
    if not items:
        raise ValueError("src_dirs must not be empty")
    unique: list[Path] = []
    seen: set[Path] = set()
    for item in items:
        if isinstance(item, bytes) or not isinstance(item, (str, os.PathLike)):
            raise TypeError("every src_dirs entry must be a str or Path")
        try:
            candidate = Path(item).expanduser().resolve(strict=False)
        except (TypeError, OSError) as exc:
            raise ValueError(f"invalid source directory path: {item!r}") from exc
        if candidate in seen:
            continue
        try:
            candidate.stat()
        except FileNotFoundError as exc:
            raise FileNotFoundError(candidate) from exc
        except PermissionError as exc:
            raise PermissionError(
                f"cannot access source directory: {candidate}"
            ) from exc
        if not candidate.is_dir():
            raise NotADirectoryError(candidate)
        if not os.access(candidate, os.R_OK | os.X_OK):
            raise PermissionError(f"source directory is not readable: {candidate}")
        seen.add(candidate)
        unique.append(candidate)
    return tuple(unique)


def _normalize_output_directory(output_dir: str | Path) -> Path:
    """Resolve the explicit output root without creating it."""
    if isinstance(output_dir, bytes) or not isinstance(output_dir, (str, os.PathLike)):
        raise TypeError("output_dir must be a str or Path")
    if os.fspath(output_dir) in {"", b""}:
        raise ValueError("output_dir must not be empty")
    return Path(output_dir).expanduser().resolve()


def _run_task(task: _WriteTask) -> _TaskOutcome:
    result = run_file_write_task(task)
    if result.succeeded:
        return _TaskOutcome(task=task, succeeded=True)
    issue = ConsolidateDirectoriesIssue(
        source=task.source_path,
        error=result.error or "consolidate_failed",
        destination=task.destination,
        reason_code=result.reason_code or "consolidate_failed",
    )
    return _TaskOutcome(task=task, succeeded=False, issue=issue)


def _iter_task_outcomes(
    tasks: list[_WriteTask], workers: int
) -> Iterator[_TaskOutcome]:
    return iter_thread_map(tasks, _run_task, workers)


def consolidate_directories(
    src_dirs: Iterable[str | Path],
    output_dir: str | Path,
    *,
    mode: Literal["symlink", "copy"] = "symlink",
    pattern: str = "*",
    on_conflict: Literal["error", "skip", "overwrite"] = "error",
    max_workers: int | None = None,
    max_error_samples: int = 20,
    save_report: bool | None = True,
    save_log: bool = True,
) -> ConsolidateDirectoriesSummary:
    """Merge files from several directory roots using their relative paths.

    A matched source file at ``source_dir / relative_path`` is placed at
    ``output_dir / relative_path``. Source root names are not retained, equal
    relative directories merge naturally, and unmatched empty directories are
    never created. This is a generic filesystem operation: it does not read
    waveform samples, parse headers, rename files, or apply seismic rules.

    Args:
        src_dirs: Iterable of source root directories. A single ``str`` or
            ``Path`` is rejected because it is commonly a mistaken iterable.
            Each root is normalized and resolved; duplicates are removed while
            first-seen input order is retained. Roots are not required to share
            a name, parent, or filesystem. A one-shot iterator is consumed once.
        output_dir: Output root. Created when absent; an existing tree is never
            cleared, so it supports incremental runs. It must not equal, contain,
            or be contained by any source root, including through symlinks.
        mode: ``"symlink"`` (default) creates one absolute symlink per matched
            file to the file's normalized canonical target. A source file that is
            itself a symlink links directly to its real file, avoiding extra
            chains. ``"copy"`` writes a complete independent copy with
            :func:`shutil.copy2` and commits it atomically from a temporary file
            beside the destination. Symlink failures never fall back to copying.
        pattern: Global glob matched against each file's path relative to its
            source root, using pathlib ``Path.match`` semantics. A pattern with
            no separator matches a basename at any depth (``"*.sac"``); a
            pattern containing ``/`` matches that relative-path suffix at any
            depth (``"group1/*.dat"``). Use forward slashes for path
            separators. Hidden files and directories are included, and only
            files are tested. A leading ``**/`` is also tried without the
            prefix so it matches root-level files. The default ``"*"`` matches
            every regular file and file symlink; no format filter is applied.
        on_conflict: Conflict policy for duplicate relative paths or an existing
            destination. ``"error"`` (default) raises ``ValueError`` after
            preflight and before any file operation. ``"skip"`` keeps an
            existing destination and, for a new destination, selects the first
            source candidate in ``src_dirs`` order. ``"overwrite"`` replaces
            an existing file or link itself (never its link target) and selects
            the last source candidate for a shared destination.
        max_workers: Maximum I/O threads. ``None`` uses the project default
            ``min(5, cpu_count or 1)``. ``1`` executes serially without a pool;
            larger values use a bounded ``ThreadPoolExecutor`` with at most
            ``2 * max_workers`` pending futures. Results and conflict priority
            do not depend on scheduler order.
        max_error_samples: Maximum number of failure details in
            ``issue_samples``. All failures are still counted in
            ``error_counts`` and written to the run log incrementally.
        save_report: Write the continuously updated JSON report. ``True`` always
            writes it, ``None`` retains it only for runs with issues, and
            ``False`` disables it, following :class:`~seispy.workflow.BatchRun`.
        save_log: Write a persistent text log below ``output_dir / "logs"``.

    Returns:
        A :class:`ConsolidateDirectoriesSummary` with input, scan, destination,
        action, conflict, and failure counts, bounded issue samples, source and
        output paths, run identity, and duration. ``total == matched_files ==
        succeeded + skipped + failed``; ``unchanged`` is the subset of
        ``succeeded`` already in the required state without a write.

    Raises:
        TypeError: If ``src_dirs`` itself is a single path, is not iterable, or
            contains a non-path entry; or if ``output_dir`` is not a path.
        FileNotFoundError: If a source root does not exist.
        NotADirectoryError: If a source root or an existing output root is not
            a directory.
        PermissionError: If a source root cannot be accessed.
        ValueError: For empty inputs, invalid options, overlapping source and
            output trees, a destination conflict under ``on_conflict="error"``,
            or a structural file/directory conflict. These errors stop before
            any destination file is written.

    Notes:
        Directory symlinks inside a source are not followed or traversed; only
        symlinks whose target is a regular file are candidates. Broken file
        symlinks fail visibly with reason code ``broken_source_symlink``.
        Sockets, FIFOs, devices, and other special files are ignored. Existing
        output ancestors must be real directories: a symlink anywhere in a
        destination's ancestor chain is rejected as unsafe instead of being
        followed. Existing file destinations may be symlinks only in symlink
        mode and are never treated as a directory.

        Re-running is idempotent where possible. A destination symlink that
        already resolves to the same canonical source file is unchanged. In
        copy mode an existing regular file is compared byte for byte only when
        the destination already exists; equal content is unchanged and no file
        is recopied. Files are never hashed for new destinations. Unrelated
        files and directories already in ``output_dir`` are never removed.
        A structural file-versus-directory conflict always raises, regardless
        of ``on_conflict``; directories are never recursively removed.

        The default symlink mode does not create independent data copies.
        Editing a file through an output symlink can change its source file.
        Use ``mode="copy"`` when downstream processing will modify data. No
        source file is modified, moved, or removed by this function. Reports
        and logs use the shared batch layout below ``output_dir / "logs"``; a
        destination that would collide with those reserved run artifact paths
        raises before writing. For the recommended multi-network event workflow,
        follow this function with :func:`seispy.event.select_event_waveforms`;
        see the storage-efficient waveform processing guide.

    Examples:
        ```python
        from seispy import archive

        summary = archive.consolidate_directories(
            ["data/source_a", "data/source_b"],
            "data/consolidated",
            pattern="*.sac",
        )
        summary.total, summary.succeeded
        ```
    """
    if mode not in ("symlink", "copy"):
        raise ValueError("mode must be 'symlink' or 'copy'")
    if on_conflict not in ("error", "skip", "overwrite"):
        raise ValueError("on_conflict must be 'error', 'skip', or 'overwrite'")
    if (
        isinstance(max_error_samples, bool)
        or not isinstance(max_error_samples, int)
        or max_error_samples < 0
    ):
        raise ValueError("max_error_samples must be a non-negative integer")
    if max_workers is None:
        workers = min(5, os.cpu_count() or 1)
    elif (
        isinstance(max_workers, bool)
        or not isinstance(max_workers, int)
        or max_workers < 1
    ):
        raise ValueError("max_workers must be a positive integer or None")
    else:
        workers = max_workers
    if not isinstance(pattern, str) or not pattern:
        raise ValueError("pattern must be a non-empty relative glob")
    if Path(pattern).is_absolute() or ".." in Path(pattern).parts:
        raise ValueError("pattern must be a relative glob without '..'")

    sources = _normalize_source_directories(src_dirs)
    output = _normalize_output_directory(output_dir)
    for source in sources:
        if (
            output == source
            or output.is_relative_to(source)
            or source.is_relative_to(output)
        ):
            raise ValueError(
                "src_dirs and output_dir must be separate, non-overlapping directory trees"
            )
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(output)

    candidates: list[_SourceFile] = []
    scanned = 0
    for source in sources:
        found, count = _scan_source_directory(source, pattern)
        candidates.extend(found)
        scanned += count
    matched = len(candidates)
    groups: dict[Path, list[_SourceFile]] = {}
    for candidate in candidates:
        groups.setdefault(candidate.relative, []).append(candidate)
    _check_candidate_structure(groups)

    run_id = new_run_id()
    log_relative = Path("logs") / f"{_CONSOLIDATION_TASK}-{run_id}.log"
    report_relative = Path("logs") / "reports" / f"{_CONSOLIDATION_TASK}-{run_id}.json"
    artifact_paths: list[Path] = []
    if save_log:
        artifact_paths.append(log_relative)
    if save_report is not False:
        artifact_paths.append(report_relative)
    for artifact in artifact_paths:
        probe = artifact
        while probe != Path("."):
            if probe in groups:
                raise ValueError(
                    "output destination conflicts with reserved run artifact path: "
                    f"{probe.as_posix()}"
                )
            probe = probe.parent
        _check_artifact_file(output, artifact)

    counts = _ConsolidationCounts()
    sampler = _IssueSampler(max_error_samples)
    error_counts: dict[str, int] = {}
    pre_issues: list[ConsolidateDirectoriesIssue] = []
    tasks: list[_WriteTask] = []
    conflicts: list[str] = []
    for order, relative in enumerate(sorted(groups, key=lambda item: item.as_posix())):
        group = groups[relative]
        destination = output / relative
        state = _destination_state(output, relative)
        eligible = [candidate for candidate in group if candidate.target is not None]
        for candidate in group:
            if candidate.target is not None:
                continue
            issue = ConsolidateDirectoriesIssue(
                source=candidate.source_path,
                error=candidate.error or "unresolvable source symlink",
                destination=destination,
                reason_code="broken_source_symlink",
            )
            counts.failed += 1
            error_counts[issue.reason_code] = error_counts.get(issue.reason_code, 0) + 1
            sampler.add(order, issue)
            pre_issues.append(issue)
        if not eligible:
            continue
        if state == "absent":
            if on_conflict == "error" and len(eligible) > 1:
                conflicts.append(
                    f"{relative.as_posix()}: {len(eligible)} source files map to "
                    "one new destination"
                )
                continue
            selected = eligible[0] if on_conflict == "skip" else eligible[-1]
            losers = len(eligible) - 1
            if losers:
                counts.skipped += losers
                counts.conflicts += 1
            tasks.append(
                _WriteTask(
                    order=order,
                    output_root=output,
                    destination=destination,
                    relative=relative,
                    source=selected.target,
                    source_path=selected.source_path,
                    overwrite=False,
                    mode=mode,
                )
            )
            continue

        matches = [
            candidate
            for candidate in eligible
            if _matches_existing(candidate, destination, state, mode)
        ]
        if on_conflict == "error":
            if len(eligible) == 1 and matches:
                counts.succeeded += 1
                counts.unchanged += 1
                continue
            conflicts.append(
                f"{relative.as_posix()}: destination already exists "
                f"({len(eligible)} source files, {len(matches)} match)"
            )
            continue
        if on_conflict == "skip":
            matched_existing = matches[0] if matches else None
            if matched_existing is not None:
                counts.succeeded += 1
                counts.unchanged += 1
                counts.skipped += len(eligible) - 1
            else:
                counts.skipped += len(eligible)
            if len(eligible) > 1 or matched_existing is None:
                counts.conflicts += 1
            continue

        selected = eligible[-1]
        winner_matches = selected in matches
        losers = len(eligible) - 1
        if losers:
            counts.skipped += losers
        if winner_matches:
            counts.succeeded += 1
            counts.unchanged += 1
            if len(eligible) > 1:
                counts.conflicts += 1
            continue
        counts.conflicts += 1
        tasks.append(
            _WriteTask(
                order=order,
                output_root=output,
                destination=destination,
                relative=relative,
                source=selected.target,
                source_path=selected.source_path,
                overwrite=True,
                mode=mode,
            )
        )

    if conflicts:
        shown = "; ".join(conflicts[:5])
        remaining = len(conflicts) - 5
        if remaining > 0:
            shown += f"; ... and {remaining} more"
        raise ValueError(
            f"{len(conflicts)} destination conflict(s) under on_conflict='error': "
            f"{shown}. Choose on_conflict='skip' or on_conflict='overwrite' "
            "to resolve them."
        )

    def report_fields() -> dict[str, Any]:
        return {
            "source_dir_count": len(sources),
            "scanned_files": scanned,
            "matched_files": matched,
            "unique_destinations": len(groups),
            "succeeded": counts.succeeded,
            "skipped": counts.skipped,
            "failed": counts.failed,
            "symlinks_created": counts.symlinks_created,
            "files_copied": counts.files_copied,
            "unchanged": counts.unchanged,
            "conflicts": counts.conflicts,
            "error_counts": dict(error_counts),
            "issue_samples": sampler.samples(),
            "output_dir": output,
            "source_dirs": sources,
            "mode": mode,
            "pattern": pattern,
            "on_conflict": on_conflict,
        }

    output.mkdir(parents=True, exist_ok=True)
    src_path = sources[0] if len(sources) == 1 else None
    with BatchRun(
        _CONSOLIDATION_TASK,
        output,
        src_path=src_path,
        run_id=run_id,
        save_report=save_report,
        save_log=save_log,
    ) as run:
        run.start(total=matched, **report_fields())
        run.info(
            "run_id=%s sources=%d scanned=%d matched=%d destinations=%d "
            "mode=%s pattern=%s on_conflict=%s max_workers=%d",
            run_id,
            len(sources),
            scanned,
            matched,
            len(groups),
            mode,
            pattern,
            on_conflict,
            workers,
        )
        for issue in pre_issues:
            run.error(
                "source=%s destination=%s reason=%s message=%s",
                issue.source,
                issue.destination,
                issue.reason_code,
                issue.error,
            )
        completed = counts.succeeded + counts.skipped + counts.failed
        with progress_bar(total=matched, desc="Consolidating", unit="file") as bar:
            if completed:
                bar.update(completed)
                run.checkpoint(completed=completed, total=matched, **report_fields())
            for outcome in _iter_task_outcomes(tasks, workers):
                if outcome.succeeded:
                    counts.succeeded += 1
                    if outcome.task.mode == "symlink":
                        counts.symlinks_created += 1
                    else:
                        counts.files_copied += 1
                else:
                    issue = outcome.issue
                    if issue is None:
                        raise RuntimeError("failed consolidation task has no issue")
                    counts.failed += 1
                    error_counts[issue.reason_code] = (
                        error_counts.get(issue.reason_code, 0) + 1
                    )
                    sampler.add(outcome.task.order, issue)
                    run.error(
                        "source=%s destination=%s reason=%s message=%s",
                        issue.source,
                        issue.destination,
                        issue.reason_code,
                        issue.error,
                    )
                completed = counts.succeeded + counts.skipped + counts.failed
                bar.update(1)
                run.checkpoint(completed=completed, total=matched, **report_fields())
        summary = ConsolidateDirectoriesSummary(
            run_id=run_id,
            total=matched,
            duration_seconds=0,
            **report_fields(),
        )
        return run.complete(summary)
