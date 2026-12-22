"""Lightweight, deterministic workload comparison for symlink versus copy output."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import time

import numpy as np
import obspy

from seispy.event import select_event_waveforms


def _bulk_source(root: Path, *, count: int = 24, npts: int = 50_000) -> list[Path]:
    template = root / ".template.bin"
    template.parent.mkdir(parents=True, exist_ok=True)
    trace = obspy.Trace(np.arange(npts, dtype=np.float32))
    trace.stats.starttime = obspy.UTCDateTime("2024-01-01")
    trace.stats.sampling_rate = 1
    trace.stats.sac = {"b": 0, "o": 0}
    trace.write(str(template), format="SAC")
    paths: list[Path] = []
    for index in range(count):
        event_dir = f"202401{index // 24 + 1:02d}{index % 24:02d}0000"
        path = root / event_dir / f"STA{index:02d}.BHZ.sac"
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(template, path)
        paths.append(path)
    template.unlink()
    return paths


def _payload_bytes(root: Path) -> int:
    total = 0
    for path in root.rglob("*.sac"):
        info = path.lstat()
        if not path.is_symlink():
            total += info.st_size
    return total


def _allocated_bytes(root: Path) -> int:
    total = 0
    for path in root.rglob("*.sac"):
        total += path.lstat().st_blocks * 512
    return total


def test_symlink_output_avoids_waveform_copy_work(tmp_path):
    source = tmp_path / "input"
    files = _bulk_source(source)
    source_bytes = sum(path.stat().st_size for path in files)

    started = time.perf_counter()
    symlink = select_event_waveforms(
        source,
        tmp_path / "symlink_out",
        mode="symlink",
        max_workers=4,
    )
    symlink_wall_seconds = time.perf_counter() - started
    started = time.perf_counter()
    copied = select_event_waveforms(
        source,
        tmp_path / "copy_out",
        mode="copy",
        max_workers=4,
    )
    copy_wall_seconds = time.perf_counter() - started

    assert symlink.selected_files == copied.selected_files == len(files)
    assert symlink.symlinks_created == copied.files_copied == len(files)
    assert symlink.copied_bytes == 0
    assert copied.copied_bytes == source_bytes
    assert _payload_bytes(tmp_path / "symlink_out") == 0
    assert _payload_bytes(tmp_path / "copy_out") == source_bytes

    metrics = {
        "files": len(files),
        "payload_bytes": source_bytes,
        "symlink": {
            "wall_seconds": symlink_wall_seconds,
            "duration_seconds": symlink.duration_seconds,
            "scan_seconds": symlink.scan_seconds,
            "selection_seconds": symlink.selection_seconds,
            "materialization_seconds": symlink.materialization_seconds,
            "copied_bytes": symlink.copied_bytes,
            "symlinks_created": symlink.symlinks_created,
            "allocated_bytes": _allocated_bytes(tmp_path / "symlink_out"),
        },
        "copy": {
            "wall_seconds": copy_wall_seconds,
            "duration_seconds": copied.duration_seconds,
            "scan_seconds": copied.scan_seconds,
            "selection_seconds": copied.selection_seconds,
            "materialization_seconds": copied.materialization_seconds,
            "copied_bytes": copied.copied_bytes,
            "files_copied": copied.files_copied,
            "allocated_bytes": _allocated_bytes(tmp_path / "copy_out"),
        },
    }
    print("event_selection_benchmark=" + json.dumps(metrics, sort_keys=True))
    assert os.path.isdir(tmp_path / "symlink_out")
