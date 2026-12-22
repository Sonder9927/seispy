"""Phase-preserving waveform decimation workflows."""

import logging
import os
import subprocess
from dataclasses import dataclass
from functools import cache, partial
from importlib.resources import files
from pathlib import Path
from typing import Callable, Sequence

import obspy
import numpy as np
from seispy._file_operations import (
    destination_state,
    inspect_source_file,
    same_file_identity,
)
from seispy._pool import process_batches, validate_files_per_pool
from seispy.workflow import (
    BatchRun,
    BatchSummary,
    commit_output,
    new_run_id,
    resolve_separate_directory_trees,
    temporary_output_path,
)
from scipy.signal import resample_poly
from seispy.progress import progress_bar, resolve_worker_call

logger = logging.getLogger(__name__)
DEFAULT_BATCH_SIZE = 100


@dataclass(frozen=True)
class DecimationIssue:
    """A sampled decimation failure."""

    source: Path
    destination: Path
    error: str


@dataclass(frozen=True)
class _WorkerSummary:
    total: int = 0
    succeeded: int = 0
    failed: int = 0
    issue_samples: tuple[DecimationIssue, ...] = ()


@dataclass(frozen=True)
class DecimationSummary(BatchSummary):
    """Summarize a potentially large decimation run.

    This class is returned by :func:`decimate_waveforms`; applications
    normally do not instantiate it directly.

    Attributes:
        run_id: Unique identifier for the processing run.
        total: Number of waveform files considered.
        succeeded: Number of files decimated successfully.
        failed: Number of files that failed processing.
        issue_samples: Bounded sample of decimation failures.
        output_dir: Separate root containing decimated waveform files.
        regular_input_files: Number of ordinary input files (after matching).
        symlink_input_files: Number of file-level symlink inputs used.
        broken_symlinks: Number of those symlinks that could not be resolved.
        duration_seconds: Total elapsed wall-clock time.
        report_path: JSON report path when a report was generated.

    Examples:
        ```python
        summary = decimate_waveforms(...)
        print(f"{summary.succeeded}/{summary.total}")
        ```
    """

    total: int
    succeeded: int
    failed: int
    issue_samples: tuple[DecimationIssue, ...]
    output_dir: Path
    regular_input_files: int
    symlink_input_files: int
    broken_symlinks: int

    @property
    def has_issues(self) -> bool:
        return bool(self.failed)


def decimate_waveforms(
    src_dir: str | Path,
    factors: int | Sequence[int],
    backend: str = "scipy",
    pattern: str = "*.sac",
    max_workers: int = 5,
    files_per_pool: int | None = 1024,
    *,
    output_dir: str | Path | None = None,
    max_error_samples: int = 20,
    save_report: bool | None = True,
    save_log: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
    output_format: str | None = None,
) -> DecimationSummary:
    """Decimate SAC or MiniSEED files in balanced process batches.

    Both adapters accept the same ordered sequence of SAC-compatible integer
    factors. The SciPy adapter applies bundled SAC Community symmetric FIR
    filters with delay-compensated polyphase filtering and needs no SAC
    installation; the SAC adapter invokes ``DECIMATE``.
    Files keep their relative names under a separate output tree. By default,
    that tree is the sibling directory ``<src_dir>_decimated``. Source files
    are never modified or removed. File-level symbolic links, including chains
    that resolve outside ``src_dir``, are read transparently using their
    logical path and name. Directory symlinks inside the input tree are not
    traversed. Every decimated result is a new ordinary file; outputs are never
    symlinks. Existing output symlinks are replaced as links, and symlink
    ancestors that would escape ``output_dir`` are rejected per file.

    This computational stage reads after
    :func:`seispy.event.select_event_waveforms` or the linked dataset from
    :func:`seispy.archive.consolidate_directories`; its actual output can be
    passed to :func:`seispy.event.trim_event_waveforms`. There is no symlink
    output mode.

    Args:
        output_format: None preserves each input format; otherwise "sac" or
            "mseed". MiniSEED uses FLOAT32 encoding for filtered samples.
            SAC output requires one trace per input file.
        src_dir: Root directory searched recursively for waveform files.
        factors: One factor or an ordered sequence of factors from 2 through 7.
            The output rate is the input rate divided by their product.
        backend: Processing backend, ``"scipy"`` or ``"sac"``. SciPy uses pinned,
            bundled SAC Community FIR coefficients; only the SAC backend needs
            a SAC installation. Both preserve sample alignment.
        pattern: Recursive file pattern below ``src_dir``.
        files_per_pool: Input files per pool generation across all workers.
            Defaults to 1024; None disables recycling. Workers use the platform
            default start method, so scripts need a __main__ guard on spawn
            platforms (macOS, Windows). This is not a per-file memory limit.
        max_workers: Maximum number of file-batch worker processes.
        output_dir: Optional output root. A sibling directory is used by default.
        max_error_samples: Maximum number of failures retained in the summary.
        save_report: Write a continuously updated JSON report. Defaults to
            ``True``. ``None`` retains it only when issues occur.
        save_log: Write a persistent run log. Defaults to ``True``.
        batch_size: Maximum files handled by one worker task. With the SAC
            adapter, each batch is handled by one SAC process.

    Returns:
        Processing counts, sampled errors, output location, and run duration.

    Raises:
        NotADirectoryError: If ``src_dir`` does not exist.
        ValueError: If the backend, limits, or output policy is invalid.

    Examples:
        ```python
        summary = decimate_waveforms(
            "data/sac", [5, 5, 4], output_dir="data/decimated",
        )
        summary.output_dir.name
        # => 'decimated'
        ```
    """
    validate_files_per_pool(files_per_pool)
    run_id = new_run_id()
    backend = backend.lower()
    src_path = Path(src_dir).expanduser().resolve()
    if not src_path.is_dir():
        raise NotADirectoryError(f"Source directory does not exist: {src_path}")
    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")
    if max_error_samples < 0:
        raise ValueError("max_error_samples cannot be negative")
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    values = _normalize_factors(factors)
    worker = _decimation_backend(backend)
    if output_format is not None:
        output_format = output_format.lower()
        if output_format not in {"sac", "mseed"}:
            raise ValueError("output_format must be sac, mseed, or None")
        if backend == "sac" and output_format != "sac":
            raise ValueError("the SAC backend only supports SAC input and output")
        if backend == "scipy":
            worker = partial(worker, output_format=output_format)
    output_path = _resolve_output_dir(src_path, output_dir)
    worker_sample_limit = min(max_error_samples, 1)

    targets, regular_input_files, symlink_input_files, broken_symlinks = (
        _scan_input_files(src_path, pattern)
    )
    destinations = [
        _destination_for(target, src_path, output_path, output_format)
        for target in targets
    ]
    if len(set(destinations)) != len(destinations):
        raise ValueError("output_format maps multiple inputs to the same output path")
    if backend == "sac":
        for target in targets:
            if target.is_symlink() and not target.exists():
                continue
            headers = obspy.read(target, headonly=True)
            if any(getattr(trace.stats, "_format", None) != "SAC" for trace in headers):
                raise ValueError("the SAC backend only supports SAC input")
    with BatchRun(
        "decimate",
        output_path,
        src_path=src_path,
        run_id=run_id,
        save_report=save_report,
        save_log=save_log,
        logger=logger,
    ) as run:
        run.start(
            total=len(targets),
            succeeded=0,
            failed=0,
            issue_samples=(),
            output_dir=output_path,
            regular_input_files=regular_input_files,
            symlink_input_files=symlink_input_files,
            broken_symlinks=broken_symlinks,
        )
        run.info(
            "run_id=%s backend=%s src_dir=%s output_dir=%s "
            "factors=%s pattern=%s max_workers=%d batch_size=%d",
            run_id,
            backend,
            src_path,
            output_path,
            values,
            pattern,
            max_workers,
            batch_size,
        )
        compact = _run_decimation_batches(
            targets,
            worker,
            values,
            src_path,
            output_path,
            worker_sample_limit,
            max_workers,
            max_error_samples,
            run,
            batch_size=batch_size,
            files_per_pool=files_per_pool,
        )
        summary = run.complete(
            DecimationSummary(
                run_id=run_id,
                total=compact.total,
                succeeded=compact.succeeded,
                failed=compact.failed,
                issue_samples=compact.issue_samples,
                output_dir=output_path,
                duration_seconds=0,
                regular_input_files=regular_input_files,
                symlink_input_files=symlink_input_files,
                broken_symlinks=broken_symlinks,
            )
        )
        for error in summary.issue_samples:
            run.error(
                "run_id=%s source=%s destination=%s error=%s",
                run_id,
                error.source,
                error.destination,
                error.error,
            )
        if summary.failed > len(summary.issue_samples):
            run.warning(
                "run_id=%s error_samples_truncated shown=%d total_errors=%d",
                run_id,
                len(summary.issue_samples),
                summary.failed,
            )
    print(
        f"Decimation complete [{run_id}]: {summary.succeeded} succeeded, "
        f"{summary.failed} failed."
    )
    return summary


def _run_decimation_batches(
    targets,
    worker,
    values,
    src_path,
    output_path,
    worker_sample_limit,
    max_workers,
    max_error_samples,
    run,
    *,
    batch_size,
    files_per_pool=1024,
):
    compact = _WorkerSummary()
    total = len(targets)
    with (
        process_batches(
            targets,
            worker,
            (values, src_path, output_path, worker_sample_limit),
            max_workers=max_workers,
            batch_size=batch_size,
            files_per_pool=files_per_pool,
            run=run,
            operation="decimate_waveforms",
        ) as results,
        progress_bar(total=total, desc="Decimating", unit="file") as bar,
    ):
        for batch, future in results:
            try:
                result = resolve_worker_call(future.result())
            except Exception as exc:
                result = _failed_batch(
                    batch, src_path, output_path, exc, worker_sample_limit
                )
            compact = _combine_batches((compact, result), max_error_samples)
            bar.update(result.total)
            run.checkpoint(
                completed=compact.total,
                total=total,
                succeeded=compact.succeeded,
                failed=compact.failed,
                issue_samples=compact.issue_samples,
                output_dir=output_path,
            )
    return compact


def _normalize_factors(factors):
    values = (factors,) if isinstance(factors, int) else tuple(factors)
    if not values or any(
        isinstance(value, bool) or not isinstance(value, int) or not 2 <= value <= 7
        for value in values
    ):
        raise ValueError("decimation factors must be integers from 2 through 7")
    return values


def _decimation_backend(backend) -> Callable:
    if backend == "scipy":
        return _scipy_decimate_batch
    if backend == "sac":
        return _sac_decimate_batch
    raise ValueError(f"Unknown backend: {backend}")


def _resolve_output_dir(src_path, output_dir):
    destination = (
        output_dir
        if output_dir is not None
        else src_path.with_name(f"{src_path.name}_decimated")
    )
    _, destination = resolve_separate_directory_trees(src_path, destination)
    destination.mkdir(parents=True, exist_ok=True)
    return destination


def _destination_for(target, src_root, output_dir, output_format=None):
    destination = output_dir / target.relative_to(src_root)
    if output_format is not None:
        destination = destination.with_suffix("." + output_format)
    return destination


def _scan_input_files(directory, pattern):
    targets = []
    regular = symlinks = broken = 0
    for path in sorted(directory.rglob(pattern)):
        inspected = inspect_source_file(path)
        if inspected is None:
            continue
        is_symlink, target, _error = inspected
        targets.append(path)
        if is_symlink:
            symlinks += 1
            if target is None:
                broken += 1
        else:
            regular += 1
    return targets, regular, symlinks, broken


def _input_files(directory, pattern):
    return _scan_input_files(directory, pattern)[0]


def _check_decimation_destination(target, destination, output_dir):
    destination_state(output_dir, destination.relative_to(output_dir))
    if same_file_identity(destination, target):
        raise ValueError(
            f"output destination is the same actual file as source: {destination}"
        )


def _batched(values, size):
    for start in range(0, len(values), size):
        yield tuple(values[start : start + size])


def _combine_batches(batches, limit):
    samples = []
    for batch in batches:
        samples.extend(batch.issue_samples[: max(0, limit - len(samples))])
    return _WorkerSummary(
        sum(x.total for x in batches),
        sum(x.succeeded for x in batches),
        sum(x.failed for x in batches),
        tuple(samples),
    )


def _failed_batch(targets, src_root, output_dir, exc, limit):
    error = f"{type(exc).__name__}: {exc}"
    samples = tuple(
        DecimationIssue(
            target,
            _destination_for(target, src_root, output_dir),
            error,
        )
        for target in targets[:limit]
    )
    return _WorkerSummary(len(targets), 0, len(targets), samples)


def _scipy_decimate_batch(
    targets,
    factors,
    src_root,
    output_dir,
    max_error_samples,
    *,
    output_format=None,
):
    succeeded = failed = 0
    samples = []
    for target in targets:
        destination = _destination_for(target, src_root, output_dir, output_format)
        temporary = None
        try:
            _check_decimation_destination(target, destination, output_dir)
            temporary = temporary_output_path(destination)
            stream = obspy.read(target)
            input_format = getattr(stream[0].stats, "_format", "SAC").upper()
            format_name = (output_format or input_format).upper()
            if format_name not in {"SAC", "MSEED"}:
                raise ValueError("only SAC and MiniSEED inputs are supported")
            if format_name == "SAC" and len(stream) != 1:
                raise ValueError("SAC output requires a single trace per input file")
            for trace in stream:
                _sac_compatible_decimate_trace(trace, factors)
            options = {"encoding": "FLOAT32"} if format_name == "MSEED" else {}
            stream.write(str(temporary), format=format_name, **options)
            commit_output(temporary, destination, overwrite=True)
            succeeded += 1
        except Exception as exc:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            failed += 1
            if len(samples) < max_error_samples:
                samples.append(
                    DecimationIssue(target, destination, f"{type(exc).__name__}: {exc}")
                )
    return _WorkerSummary(len(targets), succeeded, failed, tuple(samples))


@cache
def _sac_fir_coefficients(factor):
    filter_file = _sac_filter_file(factor)
    tokens = filter_file.read_text(encoding="ascii").split()
    half_length = int(tokens[7])
    half = np.asarray(tokens[8:], dtype=np.float64)
    if len(half) != half_length:
        raise RuntimeError(f"invalid SAC decimation filter: {filter_file}")
    return np.concatenate((half[:0:-1], half))


def _sac_filter_file(factor):
    """Return pinned package data, including when installed from a wheel."""
    _normalize_factors(factor)
    return files("seispy.waveform").joinpath("_fir", f"dec{factor}")


def _sac_compatible_decimate_trace(trace, factors):
    data = np.asarray(trace.data, dtype=np.float64)
    for factor in factors:
        data = resample_poly(
            data,
            up=1,
            down=factor,
            window=_sac_fir_coefficients(factor),
            padtype="constant",
        )
        trace.stats.sampling_rate /= factor
    trace.data = np.asarray(data, dtype=np.float32)


def _sac_decimate_batch(targets, factors, src_root, output_dir, limit):
    environment = os.environ.copy()
    environment["SAC_DISPLAY_COPYRIGHT"] = "0"
    jobs = []
    samples = []
    pre_failed = 0
    commands = ["readerr badfile fatal"]
    for target in targets:
        destination = _destination_for(target, src_root, output_dir)
        try:
            _check_decimation_destination(target, destination, output_dir)
            temporary = temporary_output_path(destination)
        except Exception as exc:
            pre_failed += 1
            if len(samples) < limit:
                samples.append(
                    DecimationIssue(target, destination, f"{type(exc).__name__}: {exc}")
                )
            continue
        jobs.append((target, destination, temporary))
        commands.append(f"r {target}")
        commands.extend(f"decimate {factor}" for factor in factors)
        commands.append(f"w {temporary}")
    commands.append("q")
    try:
        completed = subprocess.run(
            ["sac"],
            input=("\n".join(commands) + "\n").encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=environment,
            check=False,
        )
        process_error = None
        if completed.returncode:
            detail = completed.stderr.decode(errors="replace").strip()
            process_error = RuntimeError(
                detail or f"SAC exited with {completed.returncode}"
            )
    except Exception as exc:
        process_error = exc

    succeeded = 0
    failed = pre_failed
    for target, destination, temporary in jobs:
        try:
            if process_error is not None:
                raise process_error
            commit_output(temporary, destination, overwrite=True)
            succeeded += 1
            continue
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        temporary.unlink(missing_ok=True)
        failed += 1
        if len(samples) < limit:
            samples.append(DecimationIssue(target, destination, error))
    return _WorkerSummary(len(targets), succeeded, failed, tuple(samples))
