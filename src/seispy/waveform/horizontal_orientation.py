"""Correct two SAC channels to geographic north and east."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from enum import Enum, auto
from collections.abc import Sequence
from pathlib import Path
import logging
from numbers import Real
import os
from shutil import copyfile
from tempfile import TemporaryDirectory

import numpy as np
import obspy
from obspy.core.inventory import Inventory

from seispy.waveform._correction import mark, read_one, write_group
from seispy.waveform.orientation import _directions
from seispy.workflow import resolve_separate_directory_trees

_LOGGER = logging.getLogger(__name__)
_DEFAULT_MAX_ABS_DIP = 1.0
_TIME_TOLERANCE_SAMPLES = 1e-5
_TIME_PRECISION_NS = 1000  # ObsPy SAC timestamps are rounded to microseconds.


@dataclass(frozen=True)
class HorizontalOrientationIssue:
    """One failed pair or unmatched/unreadable source file."""

    source: Path
    error: str


@dataclass(frozen=True)
class HorizontalOrientationSummary:
    """Pair counts exclude files that could not be paired or inspected."""

    total_pairs: int
    rotated_pairs: int
    failed_pairs: int
    unpaired_files: int
    invalid_files: int
    issue_samples: tuple[HorizontalOrientationIssue, ...]

    skipped_files: int = 0
    conflict_pairs: int = 0
    recovery_failed_pairs: int = 0
    tail_adjusted_pairs: int = 0
    preflight: bool = False
    preflight_tail_adjustment_pairs: int = 0
    no_correction_pairs: int = 0

    @property
    def ready_pairs(self) -> int:
        """Pairs that passed preflight or were handled successfully in rotation mode."""
        return (
            self.total_pairs - self.failed_pairs
            if self.preflight
            else self.rotated_pairs + self.no_correction_pairs
        )

    @property
    def has_issues(self):
        return bool(self.failed_pairs or self.unpaired_files or self.invalid_files)


@dataclass(frozen=True)
class _PairTask:
    paths: tuple[Path, Path]
    headers: tuple[obspy.Trace, obspy.Trace]
    destinations: tuple[Path, Path] | None = None
    error: Exception | None = None


class _PairStatus(Enum):
    READY = auto()
    NO_CORRECTION = auto()
    ROTATED = auto()
    FAILED = auto()


@dataclass(frozen=True)
class _PairResult:
    status: _PairStatus
    tail_adjustment: bool = False
    issue: HorizontalOrientationIssue | None = None
    error_type: type[Exception] | None = None


def _destination(path, channel, output_channel):
    if channel == output_channel:
        return path
    tokens = path.name.split(".")
    if tokens.count(channel) == 1:
        tokens[tokens.index(channel)] = output_channel
        return path.with_name(".".join(tokens))
    return path.with_name(f"{path.stem}.{output_channel}{path.suffix}")


def _metadata_index(inventory):
    index = defaultdict(list)
    for net in inventory:
        for sta in net:
            for channel in sta:
                index[(net.code, sta.code, channel.location_code, channel.code)].append(
                    (net, sta, channel)
                )
    return index


def _direction(index, trace):
    stats = trace.stats
    candidates = []
    for net, sta, channel in index.get(
        (stats.network, stats.station, stats.location, stats.channel), ()
    ):
        nodes = (net, sta, channel)
        if all(
            (node.start_date is None or node.start_date <= stats.starttime)
            and (node.end_date is None or node.end_date >= stats.endtime)
            for node in nodes
        ):
            candidates.append((sta, channel))
    if len(candidates) != 1:
        raise ValueError(
            f"Expected one full-coverage metadata epoch for {trace.id}; found {len(candidates)}"
        )
    return _directions(*candidates[0], False, False)


def _start_tolerance_ns(rate):
    return max(_TIME_PRECISION_NS, 1e9 * _TIME_TOLERANCE_SAMPLES / rate)


def _compatible(first, second):
    a, b = first.stats, second.stats
    return (
        a.sampling_rate == b.sampling_rate
        and abs(a.npts - b.npts) <= 1
        and abs(a.starttime.ns - b.starttime.ns) <= _start_tolerance_ns(a.sampling_rate)
    )


def _grid_diagnostic(source, candidate):
    path, trace = source
    other, counterpart = candidate
    a, b = trace.stats, counterpart.stats
    delta_ns = b.starttime.ns - a.starttime.ns
    sample_delta = b.npts - a.npts
    reasons = []
    if a.sampling_rate != b.sampling_rate:
        reasons.append("Different sampling rates")
        phase = "n/a (different sampling rates)"
    else:
        delta_samples = delta_ns * a.sampling_rate / 1e9
        phase_ms = (delta_samples - round(delta_samples)) * 1e3 / a.sampling_rate
        phase = f"{phase_ms:+.9f} ms"
    tolerance = _start_tolerance_ns(a.sampling_rate)
    if abs(delta_ns) > tolerance:
        reasons.append("Start-time offset exceeds tolerance")
    if abs(sample_delta) > 1:
        reasons.append("Sample-count difference exceeds tolerance")
    status = "; ".join(reasons) or "Compatible sample grids"
    return (
        f"{status}: {path} -> {other} "
        f"(rates={a.sampling_rate:g}/{b.sampling_rate:g} Hz, "
        f"counts={a.npts}/{b.npts}, sample-count delta={sample_delta:+d}, "
        f"start offset={delta_ns / 1e9:+.9f} s, "
        f"start tolerance={tolerance / 1e3:g} µs, grid phase offset={phase})"
    )


def _unpaired_issue(source, other_channel, candidates, matches, reverse, overlaps):
    path, trace = source
    if not candidates:
        details = [f"Missing component {other_channel} in this directory and NSL group"]
    elif matches:
        details = [f"Ambiguous candidates for component {other_channel}"]
        for candidate in matches:
            details.append(_grid_diagnostic(source, candidate))
            others = [str(other) for other, _ in reverse[candidate[0]] if other != path]
            if others:
                details.append(f"{candidate[0]} also matches: {', '.join(others)}")
    else:
        stats = trace.stats
        intersecting = [
            entry
            for entry in candidates
            if entry[1].stats.starttime <= stats.endtime
            and stats.starttime <= entry[1].stats.endtime
        ]
        relevant = intersecting or [
            min(
                candidates,
                key=lambda entry: abs(entry[1].stats.starttime.ns - stats.starttime.ns),
            )
        ]
        details = [f"No compatible component {other_channel}"]
        details.extend(_grid_diagnostic(source, candidate) for candidate in relevant)
    details.extend(message for a, b, message in overlaps if path in (a, b))
    return HorizontalOrientationIssue(path, " | ".join(details))


def _sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _horizontal_basis(azimuths):
    angles = np.deg2rad(azimuths)
    matrix = np.column_stack((np.cos(angles), np.sin(angles)))
    if np.linalg.cond(matrix) > 1e8:
        raise ValueError("Horizontal directions are singular or ill-conditioned")
    return matrix


class _RecoveryError(OSError):
    pass


def _present(path):
    return path.exists() or path.is_symlink()


def _publish_pair(traces, paths, destinations):
    parent = destinations[0].parent
    backups = {
        path: path.with_name(path.name + ".orig")
        for path in paths
        if path in destinations
    }
    for path in destinations:
        if _present(path) and path not in backups:
            raise FileExistsError(f"Output already exists: {path}")
    for backup in backups.values():
        if _present(backup):
            raise FileExistsError(f"Original backup already exists: {backup}")

    parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".seispy-horizontal-", dir=parent) as staging:
        staged = tuple(Path(staging) / f"{i}.sac" for i in range(2))
        if traces is None:
            for source, target in zip(paths, staged, strict=True):
                copyfile(source, target)
        else:
            write_group(traces, Path(staging), False, destinations=staged)
        for path in staged:
            with path.open("rb") as handle:
                os.fsync(handle.fileno())
        moved, published = {}, []
        try:
            for source, backup in backups.items():
                # A same-directory hard link preserves the bytes before releasing
                # the original name, and fails if the backup name already exists.
                os.link(source, backup)
                moved[source] = backup
            if moved:
                _sync_directory(parent)
            for source in moved:
                source.unlink()
            if moved:
                _sync_directory(parent)
            for path, target in zip(staged, destinations, strict=True):
                os.link(path, target)
                published.append(target)
            _sync_directory(parent)
        except BaseException as error:
            recovery_errors = []
            for target in reversed(published):
                try:
                    target.unlink()
                except OSError as exc:
                    recovery_errors.append(f"{target}: {exc}")
            for source, backup in moved.items():
                try:
                    if not _present(source):
                        os.link(backup, source)
                    if not source.samefile(backup):
                        raise FileExistsError(f"Cannot restore original at {source}")
                    backup.unlink()
                except OSError as exc:
                    recovery_errors.append(f"{backup}: {exc}")
            if recovery_errors:
                detail = " | ".join(recovery_errors)
                raise _RecoveryError(
                    f"{error}; recovery incomplete: {detail}"
                ) from error
            raise


class _DipLimitError(ValueError):
    pass


def _rotate_pair(task, index, output_codes, max_abs_dip, *, preflight):
    paths = task.paths
    destinations = task.destinations
    try:
        if task.error:
            raise task.error
        traces = task.headers if preflight else [read_one(p) for p in paths]
        if not _compatible(*traces):
            raise ValueError("Components have different coverage or sample grids")
        directions = [_direction(index, tr) for tr in traces]
        exceeds_limit = [
            f"{tr.id} ({path}): Dip={dip}°"
            for path, tr, (_, dip) in zip(paths, traces, directions, strict=True)
            if abs(dip) > max_abs_dip
        ]
        if exceeds_limit:
            raise _DipLimitError(
                f"Horizontal Dip exceeds max_abs_dip={float(max_abs_dip)}°: "
                + " | ".join(exceeds_limit)
            )
        basis = _horizontal_basis([azimuth for azimuth, _ in directions])
        counts = [tr.stats.npts for tr in traces]
        tail_adjustment = counts[0] != counts[1]
        no_correction = (
            directions == [(0, 0), (90, 0)]
            and tuple(tr.stats.channel for tr in traces) == output_codes
            and not tail_adjustment
        )
        if preflight:
            status = _PairStatus.NO_CORRECTION if no_correction else _PairStatus.READY
            return _PairResult(status, tail_adjustment)
        assert destinations is not None
        if no_correction:
            if destinations != paths:
                _publish_pair(None, paths, destinations)
            return _PairResult(_PairStatus.NO_CORRECTION)

        npts = min(counts)
        samples = np.linalg.solve(
            basis, np.vstack((traces[0].data[:npts], traces[1].data[:npts]))
        )
        start = traces[0].stats.starttime
        for tr, data, code, azimuth in zip(
            traces, samples, output_codes, (0, 90), strict=True
        ):
            mark(tr, "orientation")
            tr.data = data
            tr.stats.starttime = start
            tr.stats.channel = code
            tr.stats.sac.kcmpnm = code
            tr.stats.sac.cmpaz = azimuth
            tr.stats.sac.cmpinc = 90
        _publish_pair(traces, paths, destinations)
        if tail_adjustment:
            longer = counts.index(max(counts))
            _LOGGER.info(
                "Omitted one trailing sample from %s in N/E outputs (%d shared samples)",
                paths[longer],
                npts,
            )
        return _PairResult(_PairStatus.ROTATED, tail_adjustment)
    except Exception as exc:
        issue = HorizontalOrientationIssue(paths[0], f"{type(exc).__name__}: {exc}")
        return _PairResult(_PairStatus.FAILED, issue=issue, error_type=type(exc))


def _scan_components(source, pattern, components, *, check_backups):
    groups = defaultdict(lambda: defaultdict(list))
    issues = []
    skipped = 0
    if check_backups:
        for backup in sorted(source.rglob(pattern + ".orig")):
            original = backup.with_suffix("")
            try:
                raw = obspy.read(str(backup), format="SAC", headonly=True)[0]
                if raw.stats.channel not in components:
                    continue
                current = obspy.read(str(original), format="SAC", headonly=True)[0]
                if (
                    current.id == raw.id
                    and getattr(current.stats.sac, "kuser1", "") == "SPORI"
                ):
                    continue
            except Exception:
                pass
            issues.append(
                HorizontalOrientationIssue(
                    backup, f"Incomplete original backup or output: {original}"
                )
            )
    for path in sorted(source.rglob(pattern)):
        if (
            not path.is_file()
            or any(
                part.startswith(".seispy-horizontal-")
                for part in path.relative_to(source).parts
            )
            or path.name.endswith(".sac.orig")
        ):
            continue
        try:
            if path.is_symlink() or path.resolve() != path.absolute():
                raise ValueError("Symlinked inputs are not supported")
            trace = obspy.read(str(path), format="SAC", headonly=True)[0]
            s = trace.stats
            if s.channel not in components:
                continue
            if getattr(s.sac, "kuser1", "") == "SPORI":
                skipped += 1
                continue
            key = (path.parent, s.network, s.station, s.location)
            groups[key][s.channel].append((path, trace))
        except Exception as exc:
            issues.append(
                HorizontalOrientationIssue(path, f"{type(exc).__name__}: {exc}")
            )
    return groups, issues, skipped


def _plan_pairs(groups, components):
    """Find mutually unique pairs and explain unmatched files and overlaps."""
    tasks = []
    issues = []
    for axes in groups.values():
        overlaps = []
        for entries in axes.values():
            ordered = sorted(entries, key=lambda entry: entry[1].stats.starttime.ns)
            for (a, first), (b, second) in zip(ordered, ordered[1:], strict=False):
                if first.stats.endtime >= second.stats.starttime:
                    shared = (first.stats.endtime.ns - second.stats.starttime.ns) / 1e9
                    overlaps.append(
                        (
                            a,
                            b,
                            f"Same-component segment overlap: {a} and {b} "
                            f"(previous end minus next start={shared:.9f} s)",
                        )
                    )

        first_axis, second_axis = (axes[code] for code in components)
        forward, reverse = defaultdict(list), defaultdict(list)
        for first in first_axis:
            for second in second_axis:
                if _compatible(first[1], second[1]):
                    forward[first[0]].append(second)
                    reverse[second[0]].append(first)

        used = set()
        for first, one in first_axis:
            matches = forward[first]
            reverse_unique = len(matches) == 1 and len(reverse[matches[0][0]]) == 1
            if not reverse_unique:
                issues.append(
                    _unpaired_issue(
                        (first, one),
                        components[1],
                        second_axis,
                        matches,
                        reverse,
                        overlaps,
                    )
                )
                continue
            second, two = matches[0]
            used.add(second)
            error = None
            if overlaps:
                error = ValueError(
                    " | ".join(
                        [message for _, _, message in overlaps]
                        + [_grid_diagnostic((first, one), (second, two))]
                    )
                )
            tasks.append(_PairTask((first, second), (one, two), error=error))
        for second, two in second_axis:
            if second not in used:
                issues.append(
                    _unpaired_issue(
                        (second, two),
                        components[0],
                        first_axis,
                        reverse[second],
                        forward,
                        overlaps,
                    )
                )
    return tasks, issues


def _prepare_destinations(tasks, source, output, output_codes):
    destination_counts = defaultdict(int)
    prepared = []
    for task in tasks:
        first, second = task.paths
        one, two = task.headers
        parent = output / first.parent.relative_to(source)
        destinations = (
            parent / _destination(first, one.stats.channel, output_codes[0]).name,
            parent / _destination(second, two.stats.channel, output_codes[1]).name,
        )
        for target in destinations:
            destination_counts[target] += 1
        prepared.append(replace(task, destinations=destinations))

    for task in prepared:
        for target in task.destinations:
            if destination_counts[target] > 1:
                yield replace(
                    task, error=FileExistsError(f"Multiple outputs map to {target}")
                )
                break
            if target.parent.resolve() != target.parent:
                yield replace(
                    task,
                    error=FileExistsError(
                        f"Symlinked output directory: {target.parent}"
                    ),
                )
                break
        else:
            yield task


def correct_horizontal_orientation(
    source_dir: str | Path,
    inventory: str | Path | Inventory,
    *,
    components: Sequence[str],
    output_dir: str | Path | None = None,
    output_prefix: str | None = None,
    pattern: str = "*.sac",
    max_abs_dip: float = _DEFAULT_MAX_ABS_DIP,
    max_workers: int = 5,
    preflight: bool = False,
) -> HorizontalOrientationSummary:
    """Correct two explicit raw SAC channels to geographic N/E via Inventory.

    Pair by parent directory, header network/station/location, and sample grid.
    When the rates and starts match, a difference of one trailing sample is
    allowed. Only shared samples are rotated, and the input data are preserved.
    Each trace must match a unique full-coverage metadata epoch. Reject and
    log pairs with an absolute Dip above max_abs_dip (degrees, default 1).
    This is a two-dimensional approximation using only azimuths for the solve.
    Dip is used for validation, and vertical leakage is not corrected.

    A separate output directory mirrors the source subdirectories. By default,
    write alongside inputs and preserve colliding input names as *.sac.orig.
    Other existing outputs and backups are conflicts. Run one writer per tree.
    Equal-length geographic N/E pairs with exact cardinal Azimuth and zero Dip
    are kept in place or copied unchanged to a separate output directory.

    preflight=True checks pairing and Inventory directions using SAC headers,
    skips output validation and sample reads, and writes no files.
    Overlapping segments within one channel are rejected. The function does
    not extract common windows.
    """
    if (
        isinstance(components, str)
        or len(components) != 2
        or any(
            not isinstance(code, str)
            or len(code) != 3
            or not code.isascii()
            or not code.isalnum()
            or code[-1].upper() == "Z"
            for code in components
        )
        or components[0] == components[1]
    ):
        raise ValueError(
            "components must contain two distinct three-character horizontal channel codes"
        )
    if output_prefix is None and components[0][:2] == components[1][:2]:
        output_prefix = components[0][:2]
    if (
        not isinstance(output_prefix, str)
        or len(output_prefix) != 2
        or not output_prefix.isascii()
        or not output_prefix.isalnum()
    ):
        raise ValueError(
            "Specify a two-character output_prefix for mixed channel prefixes"
        )
    output_codes = (output_prefix + "N", output_prefix + "E")
    if components[0] == output_codes[1] or components[1] == output_codes[0]:
        components = components[::-1]
    if (
        isinstance(max_abs_dip, bool)
        or not isinstance(max_abs_dip, Real)
        or not 0 <= max_abs_dip < 90
    ):
        raise ValueError("max_abs_dip must be a finite number in [0, 90) degrees")
    source = Path(source_dir).expanduser().resolve()
    output = source
    if not preflight and output_dir is not None:
        source, output = resolve_separate_directory_trees(source, output_dir)
    if not source.is_dir():
        raise NotADirectoryError(source)
    if (
        isinstance(max_workers, bool)
        or not isinstance(max_workers, int)
        or max_workers < 1
    ):
        raise ValueError("max_workers must be a positive integer")
    if not pattern or "/" in pattern or "\\" in pattern:
        raise ValueError("pattern must be a non-empty basename glob")
    inv = (
        inventory
        if isinstance(inventory, Inventory)
        else obspy.read_inventory(str(inventory))
    )
    index = _metadata_index(inv)
    groups, issues, skipped = _scan_components(
        source,
        pattern,
        components,
        check_backups=not preflight
        and output == source
        and bool(set(components).intersection(output_codes)),
    )
    invalid = len(issues)
    tasks, unpaired_issues = _plan_pairs(groups, components)
    unpaired = len(unpaired_issues)
    issues.extend(unpaired_issues)
    if not preflight:
        tasks = list(_prepare_destinations(tasks, source, output, output_codes))

    outcomes = defaultdict(int)
    conflicts = recovery_failed = tail_pairs = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for result in pool.map(
            lambda task: _rotate_pair(
                task, index, output_codes, max_abs_dip, preflight=preflight
            ),
            tasks,
        ):
            outcomes[result.status] += 1
            tail_pairs += int(result.tail_adjustment)
            if result.issue is not None:
                if result.error_type is _DipLimitError:
                    _LOGGER.warning("%s", result.issue.error)
                conflicts += int(result.error_type is FileExistsError)
                recovery_failed += int(result.error_type is _RecoveryError)
                issues.append(result.issue)
    failed = outcomes[_PairStatus.FAILED]
    no_correction_pairs = outcomes[_PairStatus.NO_CORRECTION]
    summary = HorizontalOrientationSummary(
        len(tasks),
        outcomes[_PairStatus.ROTATED],
        failed,
        unpaired,
        invalid,
        tuple(issues[:5]),
        skipped,
        conflicts,
        recovery_failed,
        tail_adjusted_pairs=0 if preflight else tail_pairs,
        preflight=preflight,
        preflight_tail_adjustment_pairs=tail_pairs if preflight else 0,
        no_correction_pairs=no_correction_pairs,
    )
    if preflight:
        outcome = (
            f"Preflight: {summary.ready_pairs}/{summary.total_pairs} pairs ready, "
            f"{tail_pairs} need one trailing sample omitted"
        )
    else:
        outcome = (
            f"Rotation: {summary.rotated_pairs}/{summary.total_pairs} pairs rotated, "
            f"{tail_pairs} with one trailing sample omitted"
        )
    print(
        f"{outcome}, {no_correction_pairs} need no correction, {failed} failed, {unpaired} unpaired files, {invalid} invalid files, "
        f"{skipped} already-corrected files, {conflicts} conflicts, "
        f"{recovery_failed} recovery failures"
    )
    for issue in summary.issue_samples:
        print(f"{issue.source}: {issue.error}")
    return summary
