"""Select existing single-trace SAC event files without rewriting samples."""

from __future__ import annotations

import csv
import math
import os
import stat
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import obspy
from obspy.io.sac import SACTrace

from seispy._file_operations import (
    FileWriteOutcome,
    FileWriteTask,
    IssueSampler,
    ScannedFile,
    check_artifact_file,
    destination_state,
    inspect_source_file,
    iter_thread_map,
    matches_existing_target,
    run_file_write_task,
    same_file_identity,
    scan_file_tree,
)
from seispy.progress import progress_bar
from seispy.waveform.integrity import TraceFilter, trace_rejection_reason
from seispy.workflow import (
    BatchRun,
    BatchSummary,
    commit_output,
    new_run_id,
    temporary_output_path,
)

_SELECTION_TASK = "select-events"


@dataclass(frozen=True)
class EventSelectionIssue:
    """A source file that could not be inspected, selected, or materialized."""

    source: Path
    error: str
    destination: Path | None = None
    reason_code: str = "selection_failed"


@dataclass(frozen=True)
class EventSelectionSummary(BatchSummary):
    """Selection and materialization counts for one event selection run.

    ``total`` is the number of candidate input files after pattern matching
    and logical-path deduplication. Candidate outcomes are mutually exclusive:
    ``total == succeeded + skipped + failed``. ``succeeded`` includes files
    newly linked or copied and already-satisfied destinations; ``unchanged``
    is the subset that needed no filesystem write. ``skipped`` counts files
    rejected by the existing scientific filters plus candidates displaced by
    conflict priority or preserved by ``on_conflict="skip"``; the latter use
    ``skipped_by_reason["conflict"]``. ``failed`` counts unreadable input,
    invalid metadata, broken source symlinks, and output failures.

    ``selected_files`` and ``selected_events`` count files and event
    directories that passed all scientific filters before conflict resolution.
    ``regular_input_files`` and ``symlink_input_files`` describe the input
    candidate files; ``broken_symlinks`` is the symlink subset that could not
    be resolved. ``conflicts`` counts destination paths that needed a policy
    decision. ``copied_bytes`` counts source bytes actually copied by this run
    and is zero in symlink mode or for unchanged copies.

    ``scan_seconds``, ``selection_seconds``, and ``materialization_seconds``
    are monotonic phase timings for the scan, scientific evaluation, and
    destination checking plus file materialization respectively. Paths are
    normalized absolute paths; ``src_path`` is set only for a single source
    argument. Run artifacts follow the shared BatchRun layout below
    ``output_dir / "logs"``.
    """

    total: int
    succeeded: int
    skipped: int
    failed: int
    skipped_by_reason: dict[str, int]
    issue_samples: tuple[EventSelectionIssue, ...]
    output_dir: Path
    errors_csv: Path | None
    mode: Literal["symlink", "copy"]
    on_conflict: Literal["error", "skip", "overwrite"]
    regular_input_files: int
    symlink_input_files: int
    broken_symlinks: int
    selected_files: int
    selected_events: int
    symlinks_created: int
    files_copied: int
    copied_bytes: int
    unchanged: int
    conflicts: int
    error_counts: dict[str, int]
    scan_seconds: float
    selection_seconds: float
    materialization_seconds: float

    @property
    def has_issues(self) -> bool:
        """Whether any input, metadata, or output operation failed."""
        return self.failed > 0


@dataclass(frozen=True)
class _SelectionCandidate:
    """One logical input candidate and its destination relative path."""

    order: int
    path: Path
    relative: Path
    is_symlink: bool
    target: Path | None
    error: str | None


@dataclass(frozen=True)
class _SelectionCriteria:
    """Validated optional filters shared by every input candidate."""

    start: Any
    end: Any
    field: str
    bounds: tuple[float | None, float | None] | None
    depth_bounds: tuple[float | None, float | None] | None
    trace_filter: TraceFilter | None


@dataclass(frozen=True)
class _Evaluation:
    """Science-filter outcome for one candidate; includes no output action."""

    order: int
    status: Literal["selected", "skipped", "failed"]
    reason: str | None = None
    error: str | None = None
    reason_code: str | None = None


@dataclass
class _SelectionTally:
    """Mutable counters accumulated while resolving and materializing plans."""

    succeeded: int = 0
    skipped: int = 0
    failed: int = 0
    symlinks_created: int = 0
    files_copied: int = 0
    copied_bytes: int = 0
    unchanged: int = 0
    conflicts: int = 0


def _range_bounds(value, maximum=None, *, label="distance"):
    if value is None:
        return None
    if len(value) != 2:
        raise ValueError(f"{label} range must contain two bounds")
    low, high = (None if x is None else float(x) for x in value)
    if any(x is not None and (not math.isfinite(x) or x < 0) for x in (low, high)):
        raise ValueError(f"{label} bounds must be finite and non-negative")
    if maximum is not None and any(x is not None and x > maximum for x in (low, high)):
        raise ValueError(f"{label} bounds must not exceed {maximum}")
    if low is not None and high is not None and low > high:
        raise ValueError(f"{label} lower bound exceeds upper bound")
    return low, high


def _absolute_logical(path: str | Path) -> Path:
    """Return a normalized absolute path without resolving its final symlink."""
    return Path(os.path.abspath(os.fspath(Path(path).expanduser())))


def _evaluate_candidate(
    candidate: _SelectionCandidate, criteria: _SelectionCriteria
) -> _Evaluation:
    """Apply the existing SAC selection criteria to one logical candidate."""
    if candidate.target is None:
        return _Evaluation(
            candidate.order,
            "failed",
            error=candidate.error or "unresolvable source symlink",
            reason_code="broken_source_symlink",
        )
    try:
        stream = obspy.read(
            str(candidate.path),
            format="SAC",
            headonly=criteria.trace_filter is None,
        )
        if len(stream) != 1:
            raise ValueError("expected a single-trace SAC file")
        trace = stream[0]
        if criteria.start is not None or criteria.end is not None:
            header = SACTrace.from_obspy_trace(trace)
            if header.o is None or not math.isfinite(header.o):
                raise ValueError("missing or invalid SAC header: o")
            origin = header.reftime + header.o
            if (criteria.start is not None and origin < criteria.start) or (
                criteria.end is not None and origin >= criteria.end
            ):
                return _Evaluation(candidate.order, "skipped", reason="time")
        if criteria.bounds is not None:
            value = getattr(trace.stats.sac, criteria.field, None)
            if value is None or not math.isfinite(value) or value < 0:
                raise ValueError(f"missing or invalid SAC header: {criteria.field}")
            if criteria.field == "gcarc" and value > 180:
                raise ValueError("invalid SAC header: gcarc exceeds 180 degrees")
            low, high = criteria.bounds
            if (low is not None and value < low) or (high is not None and value > high):
                return _Evaluation(candidate.order, "skipped", reason="distance")
        if criteria.depth_bounds is not None:
            depth = getattr(trace.stats.sac, "evdp", None)
            if depth is None or not math.isfinite(depth) or depth < 0:
                raise ValueError("missing or invalid SAC header: evdp")
            low, high = criteria.depth_bounds
            if (low is not None and depth < low) or (high is not None and depth > high):
                return _Evaluation(candidate.order, "skipped", reason="depth")
        if (
            criteria.trace_filter is not None
            and trace_rejection_reason(trace, criteria.trace_filter) is not None
        ):
            return _Evaluation(candidate.order, "skipped", reason="quality")
        return _Evaluation(candidate.order, "selected")
    except Exception as exc:
        return _Evaluation(
            candidate.order,
            "failed",
            error=f"{type(exc).__name__}: {exc}",
            reason_code="selection_failed",
        )


def _looks_like_waveform(path: Path, pattern: str) -> bool:
    return path.suffix.lower() == ".sac" or path.match(pattern)


def _leftover_waveforms(
    output: Path, pattern: str, report: Path | None, expected: set[Path]
) -> list[Path]:
    """Find non-management waveform files that are not in this selection."""
    if not output.is_dir():
        return []
    leftovers: list[Path] = []
    pending: list[tuple[Path, Path]] = [(output, Path())]
    while pending:
        directory, directory_relative = pending.pop()
        try:
            with os.scandir(directory) as iterator:
                entries = sorted(iterator, key=lambda entry: entry.name)
        except PermissionError as exc:
            raise PermissionError(
                f"cannot read existing output directory: {directory}"
            ) from exc
        for entry in entries:
            relative = directory_relative / entry.name
            if relative.parts and relative.parts[0] == "logs":
                continue
            path = Path(entry.path)
            if report is not None and path == report:
                continue
            try:
                mode = entry.stat(follow_symlinks=False).st_mode
            except OSError as exc:
                raise OSError(f"cannot inspect existing output entry: {path}") from exc
            if stat.S_ISDIR(mode):
                pending.append((path, relative))
                continue
            if not (stat.S_ISLNK(mode) or stat.S_ISREG(mode)):
                continue
            if relative not in expected and _looks_like_waveform(path, pattern):
                leftovers.append(relative)
    leftovers.sort(key=lambda item: item.as_posix())
    return leftovers


def _plan_selection_writes(
    selected: list[_SelectionCandidate],
    output: Path,
    mode: Literal["symlink", "copy"],
    on_conflict: Literal["error", "skip", "overwrite"],
    tally: _SelectionTally,
    skipped_reasons: Counter[str],
) -> list[FileWriteTask]:
    """Resolve destination conflicts and return one write task per winner."""
    groups: dict[Path, list[_SelectionCandidate]] = {}
    for candidate in selected:
        groups.setdefault(candidate.relative, []).append(candidate)
    tasks: list[FileWriteTask] = []
    conflicts: list[str] = []
    for relative in sorted(groups, key=lambda item: item.as_posix()):
        group = groups[relative]
        destination = output / relative
        state = destination_state(output, relative)
        if state == "file":
            for candidate in group:
                if candidate.target is not None and same_file_identity(
                    destination, candidate.target
                ):
                    raise ValueError(
                        "source and destination refer to the same file: "
                        f"{candidate.path} -> {destination}"
                    )
        matches = [
            candidate
            for candidate in group
            if candidate.target is not None
            and matches_existing_target(candidate.target, destination, state, mode)
        ]
        if state == "absent":
            if on_conflict == "error" and len(group) > 1:
                conflicts.append(
                    f"{relative.as_posix()}: {len(group)} selected source files "
                    "map to one destination"
                )
                continue
            winner = group[0] if on_conflict == "skip" else group[-1]
            losers = len(group) - 1
            if losers:
                tally.skipped += losers
                skipped_reasons["conflict"] += losers
                tally.conflicts += 1
            if winner.target is None:
                raise RuntimeError("selected candidate has no resolved target")
            tasks.append(
                FileWriteTask(
                    order=winner.order,
                    output_root=output,
                    destination=destination,
                    relative=relative,
                    source=winner.target,
                    source_path=winner.path,
                    overwrite=False,
                    mode=mode,
                )
            )
            continue
        if on_conflict == "error":
            if len(group) == 1 and matches:
                tally.succeeded += 1
                tally.unchanged += 1
                continue
            conflicts.append(
                f"{relative.as_posix()}: destination already exists "
                f"({len(group)} selected source files, {len(matches)} match)"
            )
            continue
        if on_conflict == "skip":
            matched_existing = matches[0] if matches else None
            losers = len(group) - (1 if matched_existing is not None else 0)
            if matched_existing is not None:
                tally.succeeded += 1
                tally.unchanged += 1
            if losers:
                tally.skipped += losers
                skipped_reasons["conflict"] += losers
            if len(group) > 1 or matched_existing is None:
                tally.conflicts += 1
            continue
        winner = group[-1]
        winner_matches = any(candidate is winner for candidate in matches)
        losers = len(group) - 1
        if losers:
            tally.skipped += losers
            skipped_reasons["conflict"] += losers
        if winner_matches:
            tally.succeeded += 1
            tally.unchanged += 1
            if len(group) > 1:
                tally.conflicts += 1
            continue
        tally.conflicts += 1
        if winner.target is None:
            raise RuntimeError("selected candidate has no resolved target")
        tasks.append(
            FileWriteTask(
                order=winner.order,
                output_root=output,
                destination=destination,
                relative=relative,
                source=winner.target,
                source_path=winner.path,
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
    return tasks


def _materialize_task(
    task: FileWriteTask,
) -> tuple[FileWriteTask, FileWriteOutcome]:
    return task, run_file_write_task(task)


def select_event_waveforms(
    src: str | Path | list[str | Path],
    output_dir: str | Path,
    *,
    pattern: str = "*.sac",
    starttime: Any = None,
    endtime: Any = None,
    distance_km: Any = None,
    distance_deg: Any = None,
    depth_km: Any = None,
    trace_filter: TraceFilter | None = None,
    mode: Literal["symlink", "copy"] = "symlink",
    on_conflict: Literal["error", "skip", "overwrite"] = "error",
    max_workers: int | None = None,
    errors_csv: str | Path | None = None,
    max_error_samples: int = 20,
    save_report: bool | None = True,
    save_log: bool = True,
) -> EventSelectionSummary:
    """Select existing single-trace SAC files and materialize the result.

    Scientific selection is unchanged: ``src`` is a directory or a list of
    directories/files; ``pattern`` is a basename glob applied to every file,
    including explicit list entries. Each file must live directly under its
    event directory; output paths are ``output_dir / source.parent.name /
    source.name``. Times are UTC event origins (SAC reference time plus ``o``),
    with an inclusive start and exclusive end. Distance ranges have inclusive
    bounds, either of which may be None. ``distance_km`` uses SAC ``dist`` and
    ``distance_deg`` uses ``gcarc``; they are mutually exclusive. Required
    missing metadata is a failure. ``depth_km`` is an inclusive depth range in
    kilometres using SAC ``evdp``, with either bound optionally None. Conditions
    are checked in time, distance, depth, quality order; only the first
    rejection is counted. No traces are trimmed.

    Ordinary files and file-level symlinks are scanned with the same visible
    filename and event-directory rules. Directory symlinks are not traversed;
    file symlinks may resolve anywhere, including outside the input tree, and
    multiple link levels are resolved to one canonical target. Broken or
    circular source symlinks are reported as failures and never read as valid
    waveforms.

    Args:
        src: Input directory, input file, or list of directories/files.
        output_dir: Separate output root, organized by event directory name.
        pattern: Non-empty basename glob matching visible input file names.
        starttime: Optional inclusive UTC event-origin lower bound.
        endtime: Optional exclusive UTC event-origin upper bound.
        distance_km: Optional inclusive ``(low, high)`` SAC ``dist`` range.
        distance_deg: Optional inclusive ``(low, high)`` SAC ``gcarc`` range.
        depth_km: Optional inclusive ``(low, high)`` SAC ``evdp`` range.
        trace_filter: Optional :class:`~seispy.waveform.TraceFilter` policy.
        mode: ``"symlink"`` (default) creates one absolute file-level link per
            selected file directly to its canonical real target; output event
            directories remain real directories. ``"copy"`` copies content and
            metadata with ``shutil.copy2`` through an atomic temporary file.
            The input symlink type does not choose the output mode.
        on_conflict: Destination conflict policy. ``"error"`` (default) raises
            ``ValueError`` after preflight and before writing. ``"skip"``
            preserves an existing destination. ``"overwrite"`` replaces the
            destination file or link itself, never the file it points to.
            Multiple selected sources mapping to one destination follow the
            same first/last source-order rule as :func:`seispy.archive.consolidate_directories`.
        max_workers: Maximum I/O threads. ``None`` uses the project default
            ``min(5, cpu_count or 1)``; ``1`` runs serially. At most
            ``2 * max_workers`` futures are pending at once.
        errors_csv: Optional CSV listing every failure in source,error columns.
            Existing error CSV files are replaced. It may not overlap an input
            tree and cannot equal ``output_dir``.
        max_error_samples: Maximum failures retained in ``issue_samples``.
            ``error_counts`` and the run log still record every failure.
        save_report: Write the continuously updated JSON batch report using
            ``seispy.workflow.BatchRun`` conventions.
        save_log: Write the persistent text log below ``output_dir / "logs"``.

    Returns:
        An :class:`EventSelectionSummary` with the existing selection counts
        plus file-operation, input-symlink, conflict, byte, mode, and phase
        timing statistics.

    Raises:
        ValueError: Invalid parameters, overlapping input/output trees, a
            destination conflict under ``on_conflict="error"``, a structural
            path conflict, or leftover waveform files in ``output_dir`` that
            are not part of the current selection.
        FileNotFoundError: If an input path does not exist.
        NotADirectoryError: If the existing output path is not a directory.

    Notes:
        The complete destination set is determined before writing. If
        ``output_dir`` already contains a waveform file from an earlier
        different selection, the run stops before writing and asks for a new
        output directory. Existing matching files, logs, reports, and the
        configured error CSV are not leftovers. Files are never deleted;
        ``on_conflict="overwrite"`` does not synchronize or clear the tree.
        In symlink mode, editing through an output link can modify the original
        waveform; use ``mode="copy"`` before in-place processing. This function
        is the event-specific stage after
        :func:`seispy.archive.consolidate_directories` and before
        :func:`seispy.waveform.decimate_waveforms` or
        :func:`seispy.event.trim_event_waveforms` in the storage-efficient
        waveform processing workflow.

    Examples:
        ```python
        from seispy import event

        summary = event.select_event_waveforms(
            "data/events",
            "data/events_selected",
            pattern="*.BHZ.*.sac",
            distance_deg=(30, 90),
            mode="symlink",
        )
        ```
    """
    if mode not in ("symlink", "copy"):
        raise ValueError("mode must be 'symlink' or 'copy'")
    if on_conflict not in ("error", "skip", "overwrite"):
        raise ValueError("on_conflict must be 'error', 'skip', or 'overwrite'")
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
    if (
        isinstance(max_error_samples, bool)
        or not isinstance(max_error_samples, int)
        or max_error_samples < 0
    ):
        raise ValueError("max_error_samples must be a non-negative integer")
    if not isinstance(pattern, str) or not pattern or "/" in pattern or "\\" in pattern:
        raise ValueError("pattern must be a non-empty basename glob")
    if trace_filter is not None and not isinstance(trace_filter, TraceFilter):
        raise TypeError("trace_filter must be a TraceFilter or None")
    if distance_km is not None and distance_deg is not None:
        raise ValueError("distance_km and distance_deg are mutually exclusive")
    field = "dist" if distance_km is not None else "gcarc"
    bounds = _range_bounds(
        distance_km if distance_km is not None else distance_deg,
        None if field == "dist" else 180,
    )
    depth_bounds = _range_bounds(depth_km, label="depth")
    start = obspy.UTCDateTime(starttime) if starttime is not None else None
    end = obspy.UTCDateTime(endtime) if endtime is not None else None
    if start is not None and end is not None and start >= end:
        raise ValueError("starttime must precede endtime")

    scan_started = time.perf_counter()
    entries = [src] if isinstance(src, (str, Path)) else list(src)
    input_paths = [_absolute_logical(Path(entry)) for entry in entries]
    items: list[tuple[Path, bool, Path]] = []
    for path in input_paths:
        try:
            info = os.lstat(path)
        except FileNotFoundError as exc:
            raise FileNotFoundError(path) from exc
        if stat.S_ISDIR(info.st_mode) or (stat.S_ISLNK(info.st_mode) and path.is_dir()):
            root = path.resolve()
            items.append((root, True, root))
        else:
            items.append((path, False, path.parent.resolve()))
    output = Path(output_dir).expanduser().resolve()
    report = Path(errors_csv).expanduser().resolve() if errors_csv is not None else None
    for _, _, protected in items:
        if output.is_relative_to(protected) or protected.is_relative_to(output):
            raise ValueError("output_dir must be separate from input trees")
        if report is not None and (
            report.is_relative_to(protected) or report == output
        ):
            raise ValueError(
                "errors_csv must be separate from input trees and output_dir"
            )
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(output)

    candidates: list[_SelectionCandidate] = []
    seen: set[Path] = set()
    for item_path, is_directory, _ in items:
        scanned: list[ScannedFile] = []
        if is_directory:
            scanned, _ = scan_file_tree(
                item_path, lambda relative: relative.match(pattern)
            )
        elif item_path.match(pattern):
            inspected = inspect_source_file(item_path)
            if inspected is not None:
                is_symlink, target, error = inspected
                scanned = [
                    ScannedFile(
                        item_path, Path(item_path.name), is_symlink, target, error
                    )
                ]
        for item in scanned:
            if item.path in seen:
                continue
            seen.add(item.path)
            relative = Path(item.path.parent.name) / item.path.name
            candidates.append(
                _SelectionCandidate(
                    order=len(candidates),
                    path=item.path,
                    relative=relative,
                    is_symlink=item.is_symlink,
                    target=item.target,
                    error=item.error,
                )
            )
    total = len(candidates)
    regular_input_files = sum(1 for item in candidates if not item.is_symlink)
    symlink_input_files = total - regular_input_files
    broken_symlinks = sum(
        1 for item in candidates if item.is_symlink and item.target is None
    )
    if report is not None:
        for candidate in candidates:
            if output / candidate.relative == report:
                raise ValueError("errors_csv conflicts with a waveform output")
    scan_seconds = time.perf_counter() - scan_started

    criteria = _SelectionCriteria(
        start=start,
        end=end,
        field=field,
        bounds=bounds,
        depth_bounds=depth_bounds,
        trace_filter=trace_filter,
    )
    selection_started = time.perf_counter()
    evaluation_tasks = [(candidate, criteria) for candidate in candidates]
    evaluations = list(iter_thread_map(evaluation_tasks, _evaluate_task, workers))
    selection_seconds = time.perf_counter() - selection_started
    evaluations.sort(key=lambda item: item.order)
    tally = _SelectionTally()
    skipped_reasons: Counter[str] = Counter(
        {key: 0 for key in ("time", "distance", "depth", "quality", "conflict")}
    )
    sampler: IssueSampler[EventSelectionIssue] = IssueSampler(max_error_samples)
    error_counts: dict[str, int] = {}
    failure_entries: list[tuple[int, EventSelectionIssue]] = []
    selected: list[_SelectionCandidate] = []
    for evaluation in evaluations:
        candidate = candidates[evaluation.order]
        if evaluation.status == "selected":
            selected.append(candidate)
            continue
        if evaluation.status == "skipped":
            tally.skipped += 1
            if evaluation.reason is not None:
                skipped_reasons[evaluation.reason] += 1
            continue
        issue = EventSelectionIssue(
            source=candidate.path,
            error=evaluation.error or "selection failed",
            destination=output / candidate.relative,
            reason_code=evaluation.reason_code or "selection_failed",
        )
        tally.failed += 1
        error_counts[issue.reason_code] = error_counts.get(issue.reason_code, 0) + 1
        sampler.add(candidate.order, issue)
        failure_entries.append((candidate.order, issue))
    selected_files = len(selected)
    selected_events = len({item.path.parent.name for item in selected})

    materialization_started = time.perf_counter()
    expected = {item.relative for item in selected}
    leftovers = _leftover_waveforms(output, pattern, report, expected)
    if leftovers:
        shown = ", ".join(item.as_posix() for item in leftovers[:5])
        if len(leftovers) > 5:
            shown += f", ... ({len(leftovers)} total)"
        raise ValueError(
            "output_dir contains leftover waveform files that are not part of "
            f"this selection: {shown}. Use a new output directory; existing "
            "waveforms are never deleted automatically."
        )

    run_id = new_run_id()
    log_relative = Path("logs") / f"{_SELECTION_TASK}-{run_id}.log"
    report_relative = Path("logs") / "reports" / f"{_SELECTION_TASK}-{run_id}.json"
    artifact_paths: list[Path] = []
    if save_log:
        artifact_paths.append(log_relative)
    if save_report is not False:
        artifact_paths.append(report_relative)
    for candidate in selected:
        if candidate.relative.parts[0] == "logs":
            raise ValueError(
                "output destination conflicts with reserved run artifact path: "
                f"{candidate.relative.as_posix()}"
            )
    for artifact in artifact_paths:
        probe = artifact
        while probe != Path("."):
            if probe in expected:
                raise ValueError(
                    "output destination conflicts with reserved run artifact path: "
                    f"{probe.as_posix()}"
                )
            probe = probe.parent
        check_artifact_file(output, artifact)

    tasks = _plan_selection_writes(
        selected, output, mode, on_conflict, tally, skipped_reasons
    )
    materialization_seconds = 0.0
    src_path = input_paths[0].resolve() if len(input_paths) == 1 else None

    def report_fields() -> dict[str, Any]:
        return {
            "succeeded": tally.succeeded,
            "skipped": tally.skipped,
            "failed": tally.failed,
            "skipped_by_reason": dict(skipped_reasons),
            "issue_samples": sampler.samples(),
            "output_dir": output,
            "errors_csv": report,
            "mode": mode,
            "on_conflict": on_conflict,
            "regular_input_files": regular_input_files,
            "symlink_input_files": symlink_input_files,
            "broken_symlinks": broken_symlinks,
            "selected_files": selected_files,
            "selected_events": selected_events,
            "symlinks_created": tally.symlinks_created,
            "files_copied": tally.files_copied,
            "copied_bytes": tally.copied_bytes,
            "unchanged": tally.unchanged,
            "conflicts": tally.conflicts,
            "error_counts": dict(error_counts),
            "scan_seconds": scan_seconds,
            "selection_seconds": selection_seconds,
            "materialization_seconds": materialization_seconds,
        }

    output.mkdir(parents=True, exist_ok=True)
    with BatchRun(
        _SELECTION_TASK,
        output,
        src_path=src_path,
        run_id=run_id,
        save_report=save_report,
        save_log=save_log,
    ) as run:
        run.start(total=total, **report_fields())
        run.info(
            "run_id=%s sources=%d total=%d selected=%d mode=%s "
            "on_conflict=%s max_workers=%d",
            run_id,
            len(input_paths),
            total,
            selected_files,
            mode,
            on_conflict,
            workers,
        )
        for _, issue in sorted(failure_entries):
            run.error(
                "source=%s destination=%s reason=%s message=%s",
                issue.source,
                issue.destination,
                issue.reason_code,
                issue.error,
            )
        completed = tally.succeeded + tally.skipped + tally.failed
        with progress_bar(total=total, desc="Selecting", unit="file") as bar:
            if completed:
                bar.update(completed)
                run.checkpoint(completed=completed, total=total, **report_fields())
            for task, outcome in iter_thread_map(tasks, _materialize_task, workers):
                if outcome.succeeded:
                    tally.succeeded += 1
                    tally.copied_bytes += outcome.copied_bytes
                    if task.mode == "symlink":
                        tally.symlinks_created += 1
                    else:
                        tally.files_copied += 1
                else:
                    tally.failed += 1
                    issue = EventSelectionIssue(
                        source=task.source_path,
                        error=outcome.error or "output failed",
                        destination=task.destination,
                        reason_code=outcome.reason_code or "selection_failed",
                    )
                    error_counts[issue.reason_code] = (
                        error_counts.get(issue.reason_code, 0) + 1
                    )
                    sampler.add(task.order, issue)
                    failure_entries.append((task.order, issue))
                    run.error(
                        "source=%s destination=%s reason=%s message=%s",
                        issue.source,
                        issue.destination,
                        issue.reason_code,
                        issue.error,
                    )
                completed = tally.succeeded + tally.skipped + tally.failed
                bar.update(1)
                run.checkpoint(completed=completed, total=total, **report_fields())
        materialization_seconds = time.perf_counter() - materialization_started

        if report is not None:
            ordered_failures = [
                issue for _, issue in sorted(failure_entries, key=lambda item: item[0])
            ]
            temporary = temporary_output_path(report)
            try:
                with temporary.open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.writer(handle)
                    writer.writerow(("source", "error"))
                    writer.writerows(
                        (issue.source, issue.error) for issue in ordered_failures
                    )
                commit_output(temporary, report, overwrite=True)
            finally:
                temporary.unlink(missing_ok=True)

        summary = EventSelectionSummary(
            run_id=run_id,
            total=total,
            duration_seconds=0,
            **report_fields(),
        )
        completed_summary = run.complete(summary)

    print(
        f"Selection: {completed_summary.total} files, "
        f"{completed_summary.succeeded} materialized, "
        f"{completed_summary.skipped} skipped, {completed_summary.failed} failed"
    )
    print(
        "Skipped: "
        + ", ".join(
            f"{key}={value}"
            for key, value in completed_summary.skipped_by_reason.items()
        )
    )
    for issue in completed_summary.issue_samples[:5]:
        print(f"{issue.source}: {issue.error}")
    return completed_summary


def _evaluate_task(
    task: tuple[_SelectionCandidate, _SelectionCriteria],
) -> _Evaluation:
    candidate, criteria = task
    return _evaluate_candidate(candidate, criteria)
