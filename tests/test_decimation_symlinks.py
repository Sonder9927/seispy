"""Symlink input transparency and output safety for waveform decimation."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil

import numpy as np
import obspy
import pytest

from seispy import waveform


def _write_trace(
    path: Path,
    *,
    rate: float = 40.0,
    npts: int = 1200,
    phase: float = 0.0,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    samples = np.sin(np.arange(npts, dtype=np.float32) * 0.01 + phase)
    trace = obspy.Trace(samples.astype(np.float32))
    trace.stats.network = "XX"
    trace.stats.station = "AAA"
    trace.stats.channel = "BHZ"
    trace.stats.sampling_rate = rate
    trace.stats.starttime = obspy.UTCDateTime("2024-01-01")
    trace.stats.sac = {"b": 0, "o": 0}
    trace.write(str(path), format="SAC")
    return path


def _link(link: Path, target: Path, *, directory: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"symbolic links are unavailable: {exc}")


def _relative_files(root: Path) -> set[str]:
    return {
        path.relative_to(root).as_posix()
        for path in root.rglob("*.sac")
        if path.is_file() or path.is_symlink()
    }


def test_decimate_regular_and_chained_symlink_inputs_are_equivalent(tmp_path):
    actual = tmp_path / "storage" / "original-name.dat"
    _write_trace(actual)
    regular_root = tmp_path / "regular"
    regular_file = regular_root / "event" / "a.sac"
    regular_file.parent.mkdir(parents=True)
    shutil.copyfile(actual, regular_file)

    linked_root = tmp_path / "linked"
    visible = linked_root / "event" / "a.sac"
    visible.parent.mkdir(parents=True)
    middle = tmp_path / "links" / "middle.dat"
    middle.parent.mkdir(parents=True)
    _link(middle, actual)
    _link(visible, Path(os.path.relpath(middle, visible.parent)))
    original_bytes = actual.read_bytes()
    original_mtime = actual.stat().st_mtime_ns

    regular_out = tmp_path / "regular_out"
    linked_out = tmp_path / "linked_out"
    regular = waveform.decimate_waveforms(
        regular_root,
        factors=4,
        output_dir=regular_out,
        max_workers=1,
        batch_size=2,
    )
    linked = waveform.decimate_waveforms(
        linked_root,
        factors=4,
        output_dir=linked_out,
        max_workers=1,
        batch_size=2,
    )

    for summary, regular_count, symlink_count in (
        (regular, 1, 0),
        (linked, 0, 1),
    ):
        assert summary.total == summary.succeeded == 1
        assert summary.failed == 0
        assert summary.regular_input_files == regular_count
        assert summary.symlink_input_files == symlink_count
        assert summary.broken_symlinks == 0
        assert summary.report_path.is_file()
        report = json.loads(summary.report_path.read_text(encoding="utf-8"))
        assert report["regular_input_files"] == regular_count
        assert report["symlink_input_files"] == symlink_count
        assert report["broken_symlinks"] == 0

    assert (
        _relative_files(regular_out) == _relative_files(linked_out) == {"event/a.sac"}
    )
    regular_output = regular_out / "event" / "a.sac"
    linked_output = linked_out / "event" / "a.sac"
    assert regular_output.is_file() and not regular_output.is_symlink()
    assert linked_output.is_file() and not linked_output.is_symlink()
    regular_trace = obspy.read(str(regular_output))[0]
    linked_trace = obspy.read(str(linked_output))[0]
    assert regular_trace.stats.sampling_rate == linked_trace.stats.sampling_rate == 10
    assert regular_trace.stats.npts == linked_trace.stats.npts
    assert regular_trace.stats.starttime == linked_trace.stats.starttime
    np.testing.assert_array_equal(regular_trace.data, linked_trace.data)
    assert actual.read_bytes() == original_bytes
    assert actual.stat().st_mtime_ns == original_mtime


def test_decimate_mixed_broken_and_directory_symlinks(tmp_path):
    source = tmp_path / "source"
    event_dir = source / "event"
    event_dir.mkdir(parents=True)
    regular = _write_trace(event_dir / "regular.sac")
    outside = tmp_path / "outside"
    external_file = _write_trace(outside / "external.sac")
    _link(event_dir / "linked.sac", external_file)
    _link(event_dir / "broken.sac", outside / "missing.sac")
    external_dir = tmp_path / "external_dir"
    _write_trace(external_dir / "inside.sac")
    _link(event_dir / "directory.sac", external_dir, directory=True)
    output = tmp_path / "out"

    summary = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=output,
        max_workers=1,
        batch_size=2,
        save_report=False,
        save_log=False,
    )

    assert summary.total == 3
    assert summary.succeeded == 2
    assert summary.failed == 1
    assert summary.regular_input_files == 1
    assert summary.symlink_input_files == 2
    assert summary.broken_symlinks == 1
    assert summary.issue_samples[0].source.name == "broken.sac"
    assert _relative_files(output) == {"event/regular.sac", "event/linked.sac"}
    assert not (output / "event/directory.sac").exists()
    assert regular.exists() and external_file.exists()


def test_decimate_replaces_existing_output_symlink_without_touching_target(
    tmp_path,
):
    source = tmp_path / "source"
    _write_trace(source / "event" / "a.sac")
    output = tmp_path / "out"
    victim = output / "event" / "victim.bin"
    victim.parent.mkdir(parents=True)
    victim.write_bytes(b"victim")
    destination = output / "event" / "a.sac"
    _link(destination, victim)

    summary = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=output,
        max_workers=1,
        batch_size=1,
        save_report=False,
        save_log=False,
    )

    assert summary.succeeded == 1
    assert victim.read_bytes() == b"victim"
    assert destination.is_file() and not destination.is_symlink()
    assert obspy.read(str(destination))[0].stats.sampling_rate == 10


def test_decimate_rejects_output_symlink_ancestor_escape(tmp_path):
    source = tmp_path / "source"
    _write_trace(source / "event" / "a.sac")
    output = tmp_path / "out"
    outside = tmp_path / "outside"
    output.mkdir()
    outside.mkdir()
    _link(output / "event", outside, directory=True)

    summary = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=output,
        max_workers=1,
        batch_size=1,
        save_report=False,
        save_log=False,
    )

    assert summary.failed == 1
    assert summary.succeeded == 0
    assert list(outside.rglob("*")) == []
    assert "symlink" in summary.issue_samples[0].error


def test_decimate_rejects_destination_that_is_the_actual_source_file(tmp_path):
    output = tmp_path / "out"
    actual = output / "event" / "a.sac"
    _write_trace(actual)
    source = tmp_path / "source"
    link = source / "event" / "a.sac"
    link.parent.mkdir(parents=True)
    _link(link, actual)
    before = actual.read_bytes()

    summary = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=output,
        max_workers=1,
        batch_size=1,
        save_report=False,
        save_log=False,
    )

    assert summary.failed == 1
    assert summary.succeeded == 0
    assert actual.read_bytes() == before
    assert "same actual file" in summary.issue_samples[0].error


def test_decimate_serial_and_parallel_symlink_results_match(tmp_path):
    source = tmp_path / "source"
    event = source / "event"
    event.mkdir(parents=True)
    external = tmp_path / "external"
    actual = _write_trace(external / "actual.sac", phase=0.3)
    _link(event / "linked.sac", actual)
    for index in range(3):
        _write_trace(event / f"regular_{index}.sac", phase=index * 0.5)

    serial_out = tmp_path / "serial"
    parallel_out = tmp_path / "parallel"
    serial = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=serial_out,
        max_workers=1,
        batch_size=2,
        save_report=False,
        save_log=False,
    )
    parallel = waveform.decimate_waveforms(
        source,
        factors=4,
        output_dir=parallel_out,
        max_workers=2,
        batch_size=2,
        save_report=False,
        save_log=False,
    )
    assert serial.total == parallel.total == 4
    assert serial.succeeded == parallel.succeeded == 4
    assert serial.failed == parallel.failed == 0
    assert serial.regular_input_files == parallel.regular_input_files == 3
    assert serial.symlink_input_files == parallel.symlink_input_files == 1
    assert _relative_files(serial_out) == _relative_files(parallel_out)
    for relative in _relative_files(serial_out):
        left = obspy.read(str(serial_out / relative))[0]
        right = obspy.read(str(parallel_out / relative))[0]
        assert left.stats.sampling_rate == right.stats.sampling_rate
        np.testing.assert_array_equal(left.data, right.data)
