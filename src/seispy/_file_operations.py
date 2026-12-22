"""Shared low-level filesystem primitives for archive and selection batches."""

from __future__ import annotations

import heapq
import os
import shutil
import stat
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Generic, Iterator, Literal, TypeVar

from seispy.workflow import temporary_output_path


FileMode = Literal["symlink", "copy"]
_T = TypeVar("_T")
_R = TypeVar("_R")
_Issue = TypeVar("_Issue")


class UnsafeOutputPath(ValueError):
    """An output path would leave its root through a symbolic link."""


class StructuralDestinationConflict(ValueError):
    """An output path is occupied by a path of an incompatible type."""


@dataclass(frozen=True)
class ScannedFile:
    """One logical file found below a source root."""

    path: Path
    relative: Path
    is_symlink: bool
    target: Path | None = None
    error: str | None = None


@dataclass(frozen=True)
class FileWriteTask:
    """One already-planned file write with a unique destination."""

    order: int
    output_root: Path
    destination: Path
    relative: Path
    source: Path
    source_path: Path
    overwrite: bool
    mode: FileMode


@dataclass(frozen=True)
class FileWriteOutcome:
    """Result of one materialization task."""

    succeeded: bool
    error: str | None = None
    reason_code: str | None = None
    copied_bytes: int = 0


class IssueSampler(Generic[_Issue]):
    """Retain a bounded, deterministic prefix of task-ordered issues."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._serial = 0
        self._heap: list[tuple[int, int, _Issue]] = []

    def add(self, order: int, issue: _Issue) -> None:
        self._serial += 1
        if self._limit == 0:
            return
        heapq.heappush(self._heap, (-order, -self._serial, issue))
        if len(self._heap) > self._limit:
            heapq.heappop(self._heap)

    def samples(self) -> tuple[_Issue, ...]:
        ordered = sorted(self._heap, key=lambda entry: (-entry[0], -entry[1]))
        return tuple(entry[2] for entry in ordered)


def lstat_kind(path: Path) -> str:
    """Return the lstat kind of a path without following a final symlink."""
    try:
        mode = os.lstat(path).st_mode
    except FileNotFoundError:
        return "absent"
    if stat.S_ISLNK(mode):
        return "symlink"
    if stat.S_ISDIR(mode):
        return "directory"
    if stat.S_ISREG(mode):
        return "file"
    return "other"


def check_output_ancestors(output_root: Path, relative: Path) -> bool:
    """Validate existing output ancestors and report whether all exist."""
    current = output_root
    for part in relative.parts[:-1]:
        current = current / part
        kind = lstat_kind(current)
        if kind == "absent":
            return False
        if kind == "symlink":
            raise UnsafeOutputPath(
                f"unsafe output path: symlink in destination ancestors: {current}"
            )
        if kind != "directory":
            raise StructuralDestinationConflict(
                f"structural conflict: output path component is not a directory: {current}"
            )
    return True


def destination_state(output_root: Path, relative: Path) -> str:
    """Return absent, file, or symlink, or reject an unsafe destination."""
    if not check_output_ancestors(output_root, relative):
        return "absent"
    destination = output_root / relative
    kind = lstat_kind(destination)
    if kind in {"absent", "file"}:
        return kind
    if kind == "symlink":
        try:
            target_mode = os.stat(destination).st_mode
        except OSError:
            return "symlink"
        if stat.S_ISDIR(target_mode):
            raise StructuralDestinationConflict(
                f"structural conflict: destination is a directory symlink: {destination}"
            )
        if not stat.S_ISREG(target_mode):
            raise StructuralDestinationConflict(
                f"structural conflict: destination symlink targets a special file: {destination}"
            )
        return "symlink"
    if kind == "directory":
        raise StructuralDestinationConflict(
            f"structural conflict: destination exists as a directory: {destination}"
        )
    raise StructuralDestinationConflict(
        f"structural conflict: destination is a special file: {destination}"
    )


def check_directory_chain(output_root: Path, relative: Path) -> None:
    """Require existing path components to be real directories."""
    current = output_root
    for part in relative.parts:
        current = current / part
        kind = lstat_kind(current)
        if kind == "absent":
            return
        if kind == "symlink":
            raise UnsafeOutputPath(
                f"unsafe output path: symlink in run artifact path: {current}"
            )
        if kind != "directory":
            raise StructuralDestinationConflict(
                f"structural conflict: run artifact path component is not a directory: {current}"
            )


def check_artifact_file(output_root: Path, relative: Path) -> None:
    """Reject symlink or non-file run artifacts without following them."""
    check_directory_chain(output_root, relative.parent)
    kind = lstat_kind(output_root / relative)
    if kind in {"absent", "file"}:
        return
    if kind == "symlink":
        raise UnsafeOutputPath(
            f"unsafe output path: run artifact path is a symlink: {output_root / relative}"
        )
    raise StructuralDestinationConflict(
        f"structural conflict: run artifact path is not a regular file: {output_root / relative}"
    )


def inspect_source_file(
    path: Path,
) -> tuple[bool, Path | None, str | None] | None:
    """Classify one source candidate without following directory symlinks.

    Returns ``(is_symlink, canonical_target, error)`` for a regular file or
    file-level symlink; ``None`` means a directory, directory symlink, or
    special file that must not become a candidate.
    """
    mode = os.lstat(path).st_mode
    if stat.S_ISLNK(mode):
        try:
            target_mode = os.stat(path).st_mode
        except OSError as exc:
            return True, None, f"{type(exc).__name__}: {exc}"
        if stat.S_ISDIR(target_mode) or not stat.S_ISREG(target_mode):
            return None
        return True, Path(os.path.realpath(path)), None
    if stat.S_ISREG(mode):
        return False, Path(os.path.realpath(path)), None
    return None


def scan_file_tree(
    root: Path, matches: Callable[[Path], bool]
) -> tuple[list[ScannedFile], int]:
    """Scan files below one resolved root without following directory links."""
    found: list[ScannedFile] = []
    scanned = 0
    pending = [root]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as iterator:
                entries = sorted(iterator, key=lambda entry: entry.name)
        except PermissionError as exc:
            raise PermissionError(f"cannot read source directory: {directory}") from exc
        for entry in entries:
            path = Path(entry.path)
            try:
                mode = entry.stat(follow_symlinks=False).st_mode
            except OSError as exc:
                raise OSError(f"cannot inspect source entry: {path}") from exc
            if stat.S_ISDIR(mode):
                pending.append(path)
                continue
            if not (stat.S_ISLNK(mode) or stat.S_ISREG(mode)):
                continue
            inspected = inspect_source_file(path)
            if inspected is None:
                continue
            is_symlink, target, error = inspected
            scanned += 1
            relative = path.relative_to(root)
            if matches(relative):
                found.append(ScannedFile(path, relative, is_symlink, target, error))
    found.sort(key=lambda item: item.relative.as_posix())
    return found, scanned


def same_file_content(first: Path, second: Path) -> bool:
    """Compare regular-file bytes completely, without hash caching."""
    try:
        if first.stat().st_size != second.stat().st_size:
            return False
        with first.open("rb") as left, second.open("rb") as right:
            while True:
                left_chunk = left.read(1024 * 1024)
                right_chunk = right.read(1024 * 1024)
                if left_chunk != right_chunk:
                    return False
                if not left_chunk:
                    return True
    except OSError:
        return False


def same_file_identity(first: Path, second: Path) -> bool:
    """Return whether two paths identify the same existing filesystem object."""
    try:
        return os.path.samefile(first, second)
    except OSError:
        return False


def matches_existing_target(
    target: Path, destination: Path, state: str, mode: FileMode
) -> bool:
    """Whether an existing destination already satisfies this source target."""
    if state == "absent":
        return False
    if mode == "symlink":
        return state == "symlink" and (os.path.realpath(destination) == str(target))
    return state == "file" and same_file_content(target, destination)


def _ensure_safe_parent(task: FileWriteTask) -> None:
    """Create destination parents only through real directories."""
    current = task.output_root
    for part in task.relative.parts[:-1]:
        current = current / part
        kind = lstat_kind(current)
        if kind == "absent":
            with suppress(FileExistsError):
                current.mkdir()
            kind = lstat_kind(current)
        if kind == "symlink":
            raise UnsafeOutputPath(
                f"unsafe output path: symlink in destination ancestor: {current}"
            )
        if kind != "directory":
            raise StructuralDestinationConflict(
                f"structural conflict: output path component is not a directory: {current}"
            )
    try:
        resolved_parent = task.destination.parent.resolve(strict=True)
        resolved_root = task.output_root.resolve(strict=True)
    except OSError as exc:
        raise StructuralDestinationConflict(
            f"cannot resolve destination parent: {task.destination.parent}"
        ) from exc
    if not resolved_parent.is_relative_to(resolved_root):
        raise UnsafeOutputPath(
            f"unsafe output path: destination escapes output_dir: {task.destination}"
        )


def _ensure_replaceable_destination(destination: Path) -> None:
    """Allow replacing a file or file symlink, never a directory."""
    kind = lstat_kind(destination)
    if kind in {"absent", "file"}:
        return
    if kind == "symlink":
        try:
            mode = os.stat(destination).st_mode
        except OSError:
            return
        if stat.S_ISDIR(mode):
            raise StructuralDestinationConflict(
                f"structural conflict: refusing to replace directory symlink: {destination}"
            )
        if not stat.S_ISREG(mode):
            raise StructuralDestinationConflict(
                f"structural conflict: destination symlink targets a special file: {destination}"
            )
        return
    if kind == "directory":
        raise StructuralDestinationConflict(
            f"structural conflict: refusing to replace a directory: {destination}"
        )
    raise StructuralDestinationConflict(
        f"structural conflict: refusing to replace a special file: {destination}"
    )


def _install_symlink(task: FileWriteTask) -> None:
    """Create one absolute file symlink, replacing only the link itself."""
    if not task.overwrite:
        os.symlink(str(task.source), task.destination)
        return
    _ensure_replaceable_destination(task.destination)
    temporary = temporary_output_path(task.destination)
    try:
        os.symlink(str(task.source), temporary)
        os.replace(temporary, task.destination)
    finally:
        temporary.unlink(missing_ok=True)


def _install_copy(task: FileWriteTask) -> None:
    """Stage a copy2 file beside the destination and commit atomically."""
    if task.overwrite:
        _ensure_replaceable_destination(task.destination)
    temporary = temporary_output_path(task.destination)
    try:
        shutil.copy2(task.source, temporary)
        if task.overwrite:
            os.replace(temporary, task.destination)
        else:
            os.link(temporary, task.destination)
            temporary.unlink()
    finally:
        temporary.unlink(missing_ok=True)


def _failure_reason(task: FileWriteTask, exc: Exception) -> str:
    if isinstance(exc, UnsafeOutputPath):
        return "unsafe_output_path"
    if isinstance(exc, StructuralDestinationConflict):
        return "structural_conflict"
    if isinstance(exc, FileExistsError):
        return "destination_conflict"
    if task.mode == "symlink":
        return "symlink_failed"
    return "copy_failed"


def run_file_write_task(task: FileWriteTask) -> FileWriteOutcome:
    """Materialize one task, capturing its failure instead of raising."""
    try:
        _ensure_safe_parent(task)
        if task.mode == "symlink":
            _install_symlink(task)
            return FileWriteOutcome(True)
        copied_bytes = task.source.stat().st_size
        _install_copy(task)
        return FileWriteOutcome(True, copied_bytes=copied_bytes)
    except Exception as exc:
        return FileWriteOutcome(
            False,
            error=f"{type(exc).__name__}: {exc}",
            reason_code=_failure_reason(task, exc),
        )


def iter_thread_map(
    tasks: list[_T], worker: Callable[[_T], _R], max_workers: int
) -> Iterator[_R]:
    """Run tasks serially or with at most ``2 * max_workers`` pending futures."""
    if not tasks:
        return
    if max_workers == 1:
        for task in tasks:
            yield worker(task)
        return
    executor = ThreadPoolExecutor(max_workers=max_workers)
    pending: dict[Future[_R], _T] = {}
    task_iterator = iter(tasks)
    exhausted = False
    try:
        while pending or not exhausted:
            while not exhausted and len(pending) < 2 * max_workers:
                try:
                    task = next(task_iterator)
                except StopIteration:
                    exhausted = True
                    break
                pending[executor.submit(worker, task)] = task
            if not pending:
                break
            done, _ = wait(pending.keys(), return_when=FIRST_COMPLETED)
            for future in done:
                pending.pop(future)
                yield future.result()
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
