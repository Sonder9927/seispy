"""Repeatable lightweight storage/workload comparison for the official workflow."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import time

import numpy as np
import obspy
import pytest

from seispy import archive, event, waveform


def _write_sac(path: Path, *, npts: int, rate: float, gcarc: float) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    positions = np.arange(npts, dtype=np.float32)
    data = (np.sin(positions * 0.013) + 0.2 * np.cos(positions * 0.001)).astype(
        np.float32
    )
    trace = obspy.Trace(data)
    trace.stats.network = "XX"
    trace.stats.station = "BENCH"
    trace.stats.channel = "HHZ"
    trace.stats.sampling_rate = rate
    trace.stats.starttime = obspy.UTCDateTime("2024-01-01")
    trace.stats.sac = {"b": 0, "o": 0, "evdp": 10, "gcarc": gcarc}
    trace.write(str(path), format="SAC")
    return path


def _write_benchmark_dataset(root: Path, *, npts: int = 50_000) -> list[Path]:
    sources = [
        root / "net1" / "events_deconvolved",
        root / "net2" / "events_deconvolved",
    ]
    templates = root / "templates"
    selected_template = _write_sac(
        templates / "selected.sac", npts=npts, rate=20, gcarc=30
    )
    rejected_template = _write_sac(
        templates / "rejected.sac", npts=npts, rate=20, gcarc=120
    )
    for index in range(20):
        source = sources[index % 2]
        template = rejected_template if index % 5 == 4 else selected_template
        destination = (
            source / "20240101000000" / f"XX.STA{index:02d}.00.HHZ.20240101000000.sac"
        )
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(template, destination)
    return sources


def _disk_metrics(root: Path) -> dict[str, int]:
    logical = allocated = link_bytes = symlinks = files = 0
    for path in root.rglob("*"):
        if not (path.is_symlink() or path.is_file()):
            continue
        info = path.lstat()
        allocated += info.st_blocks * 512
        if path.is_symlink():
            symlinks += 1
            link_bytes += info.st_size
        else:
            files += 1
            logical += info.st_size
    return {
        "regular_files": files,
        "symlinks": symlinks,
        "regular_data_bytes": logical,
        "symlink_name_bytes": link_bytes,
        "allocated_bytes": allocated,
    }


def _run_benchmark(base: Path, sources: list[Path], mode: str, processing: str):
    events = base / "events"
    selected = base / "events_selected"
    final = base / f"events_{processing}"

    started = time.perf_counter()
    consolidation = archive.consolidate_directories(
        sources,
        events,
        pattern="*.sac",
        mode=mode,
        max_workers=2,
        save_report=False,
        save_log=False,
    )
    consolidate_seconds = time.perf_counter() - started

    started = time.perf_counter()
    selection = event.select_event_waveforms(
        events,
        selected,
        pattern="*.sac",
        distance_deg=(0, 60),
        mode=mode,
        max_workers=2,
        save_report=False,
        save_log=False,
    )
    selection_seconds = time.perf_counter() - started

    started = time.perf_counter()
    if processing == "decimate":
        processing_summary = waveform.decimate_waveforms(
            selected,
            factors=4,
            backend="scipy",
            pattern="*.sac",
            output_dir=final,
            max_workers=2,
            files_per_pool=None,
            batch_size=8,
            save_report=False,
            save_log=False,
        )
    else:
        processing_summary = event.trim_event_waveforms(
            selected,
            final,
            time_window=(0, 60),
            reference="origin",
            pattern="*.sac",
            max_workers=2,
        )
    processing_seconds = time.perf_counter() - started
    total_seconds = consolidate_seconds + selection_seconds + processing_seconds
    return {
        "consolidation": consolidation,
        "selection": selection,
        "processing": processing_summary,
        "metrics": {
            "mode": mode,
            "processing": processing,
            "input_files": consolidation.total,
            "selected_files": selection.selected_files,
            "selection_ratio": round(selection.selected_files / consolidation.total, 4),
            "consolidate_seconds": consolidate_seconds,
            "selection_seconds": selection_seconds,
            "processing_seconds": processing_seconds,
            "total_seconds": total_seconds,
            "consolidated": _disk_metrics(events),
            "selected": _disk_metrics(selected),
            "processed": _disk_metrics(final),
        },
        "paths": {"events": events, "selected": selected, "final": final},
    }


@pytest.mark.parametrize("processing", ["decimate", "trim"])
def test_copy_and_symlink_workflow_storage_benchmark(tmp_path, processing):
    sources = _write_benchmark_dataset(tmp_path / "data")
    copy_result = _run_benchmark(
        tmp_path / "copy_workflow", sources, "copy", processing
    )
    symlink_result = _run_benchmark(
        tmp_path / "symlink_workflow", sources, "symlink", processing
    )

    copy_metrics = copy_result["metrics"]
    symlink_metrics = symlink_result["metrics"]
    for result in (copy_result, symlink_result):
        assert result["consolidation"].total == 20
        assert result["selection"].selected_files == 16
        assert result["selection"].selected_events == 1
        assert result["processing"].succeeded == 16
        assert result["processing"].failed == 0
    assert copy_result["consolidation"].files_copied == 20
    assert symlink_result["consolidation"].symlinks_created == 20
    assert symlink_result["consolidation"].files_copied == 0
    assert copy_result["selection"].files_copied == 16
    assert symlink_result["selection"].symlinks_created == 16
    assert symlink_result["selection"].copied_bytes == 0

    assert symlink_metrics["consolidated"]["regular_data_bytes"] == 0
    assert symlink_metrics["selected"]["regular_data_bytes"] == 0
    assert symlink_metrics["consolidated"]["symlinks"] == 20
    assert symlink_metrics["selected"]["symlinks"] == 16
    assert symlink_metrics["processed"]["symlinks"] == 0
    assert copy_metrics["processed"]["symlinks"] == 0
    assert symlink_metrics["processed"]["regular_files"] == 16
    assert (
        symlink_metrics["consolidated"]["allocated_bytes"]
        < copy_metrics["consolidated"]["allocated_bytes"]
    )
    assert (
        symlink_metrics["selected"]["allocated_bytes"]
        < copy_metrics["selected"]["allocated_bytes"]
    )
    assert (
        symlink_metrics["processed"]["regular_files"]
        == copy_metrics["processed"]["regular_files"]
    )
    assert symlink_metrics["selection_ratio"] == copy_metrics["selection_ratio"] == 0.8

    print(
        "workflow_storage_benchmark="
        + json.dumps(
            {
                "files": 20,
                "npts": 50_000,
                "workers": 2,
                "copy": copy_metrics,
                "symlink": symlink_metrics,
            },
            sort_keys=True,
        )
    )
