"""Symlink input transparency and output safety for event-window trimming."""

from __future__ import annotations

import os
from pathlib import Path
import shutil

import numpy as np
import obspy
from obspy.io.sac import SACTrace
import pytest

from seispy import event


def _write_event(
    root: Path,
    *,
    name: str = "NZ.STA.10.HHZ.20240101000000.sac",
    event_dir: str = "20240101000000",
    rate: float = 1.0,
    npts: int = 601,
    begin: float = 0,
    origin: float = 0,
) -> Path:
    path = root / event_dir / name
    path.parent.mkdir(parents=True, exist_ok=True)
    sac = SACTrace(
        data=np.arange(npts, dtype=np.float32),
        delta=1 / rate,
        b=begin,
        o=origin,
        a=20.5,
        t0=40.25,
        nzyear=2024,
        nzjday=1,
        nzhour=0,
        nzmin=0,
        nzsec=0,
        nzmsec=0,
        knetwk="NZ",
        kstnm="STA",
        khole="10",
        kcmpnm="HHZ",
        evdp=35,
        gcarc=45,
        cmpaz=123,
        cmpinc=90,
    )
    sac.write(str(path))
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


def test_trim_regular_and_chained_symlink_inputs_are_equivalent(tmp_path):
    actual = _write_event(
        tmp_path / "storage",
        name="real-file.dat",
        event_dir="19990101000000",
    )
    regular_root = tmp_path / "regular"
    regular_file = regular_root / "20240101000000" / "VISIBLE.sac"
    regular_file.parent.mkdir(parents=True)
    shutil.copyfile(actual, regular_file)

    linked_root = tmp_path / "linked"
    visible = linked_root / "20240101000000" / "VISIBLE.sac"
    visible.parent.mkdir(parents=True)
    middle = tmp_path / "links" / "middle.sac"
    middle.parent.mkdir(parents=True)
    _link(middle, actual)
    _link(visible, Path(os.path.relpath(middle, visible.parent)))
    original = actual.read_bytes()
    original_mtime = actual.stat().st_mtime_ns

    regular_out = tmp_path / "regular_out"
    linked_out = tmp_path / "linked_out"
    regular = event.trim_event_waveforms(
        regular_root,
        regular_out,
        time_window=(0, 60),
        max_workers=1,
    )
    linked = event.trim_event_waveforms(
        linked_root,
        linked_out,
        time_window=(0, 60),
        max_workers=1,
    )

    for summary, regular_count, symlink_count in (
        (regular, 1, 0),
        (linked, 0, 1),
    ):
        assert summary.total == summary.succeeded == 1
        assert summary.failed == 0
        assert summary.skipped == 0
        assert summary.regular_input_files == regular_count
        assert summary.symlink_input_files == symlink_count
        assert summary.broken_symlinks == 0
    assert (
        _relative_files(regular_out)
        == _relative_files(linked_out)
        == {"20240101000000/VISIBLE.sac"}
    )
    regular_output = regular_out / "20240101000000" / "VISIBLE.sac"
    linked_output = linked_out / "20240101000000" / "VISIBLE.sac"
    assert not regular_output.is_symlink()
    assert not linked_output.is_symlink()
    regular_sac = SACTrace.read(str(regular_output))
    linked_sac = SACTrace.read(str(linked_output))
    assert regular_sac.npts == linked_sac.npts == 60
    np.testing.assert_array_equal(regular_sac.data, linked_sac.data)
    assert regular_sac.b == linked_sac.b
    assert regular_sac.reftime == linked_sac.reftime
    assert actual.read_bytes() == original
    assert actual.stat().st_mtime_ns == original_mtime


def test_trim_mixed_broken_and_directory_symlinks(tmp_path):
    source = tmp_path / "source"
    event_dir = source / "20240101000000"
    event_dir.mkdir(parents=True)
    regular = _write_event(source, name="regular.sac")
    outside = tmp_path / "outside"
    target = _write_event(outside, name="target.sac")
    _link(event_dir / "linked.sac", target)
    _link(event_dir / "broken.sac", outside / "missing.sac")
    external_dir = tmp_path / "external_dir"
    _write_event(external_dir, name="inside.sac")
    _link(event_dir / "directory.sac", external_dir, directory=True)
    output = tmp_path / "out"

    summary = event.trim_event_waveforms(
        source,
        output,
        time_window=(0, 60),
        max_workers=1,
    )

    assert summary.total == 3
    assert summary.succeeded == 2
    assert summary.failed == 1
    assert summary.regular_input_files == 1
    assert summary.symlink_input_files == 2
    assert summary.broken_symlinks == 1
    assert summary.issue_samples[0].source.name == "broken.sac"
    assert _relative_files(output) == {
        "20240101000000/regular.sac",
        "20240101000000/linked.sac",
    }
    assert not (output / "20240101000000/directory.sac").exists()
    assert regular.exists() and target.exists()


def test_trim_replaces_existing_output_symlink_without_touching_target(tmp_path):
    source = tmp_path / "source"
    _write_event(source)
    output = tmp_path / "out"
    victim = output / "20240101000000" / "victim.bin"
    victim.parent.mkdir(parents=True)
    victim.write_bytes(b"victim")
    destination = output / "20240101000000" / "NZ.STA.10.HHZ.20240101000000.sac"
    _link(destination, victim)

    summary = event.trim_event_waveforms(
        source,
        output,
        time_window=(0, 60),
        overwrite=True,
        max_workers=1,
    )

    assert summary.succeeded == 1
    assert victim.read_bytes() == b"victim"
    assert destination.is_file() and not destination.is_symlink()
    assert SACTrace.read(str(destination)).npts == 60


def test_trim_rejects_destination_that_is_the_actual_source_file(tmp_path):
    output = tmp_path / "out"
    actual = _write_event(output, name="shared.sac")
    source = tmp_path / "source"
    link = source / "20240101000000" / "shared.sac"
    link.parent.mkdir(parents=True)
    _link(link, actual)
    before = actual.read_bytes()

    summary = event.trim_event_waveforms(
        source,
        output,
        time_window=(0, 60),
        max_workers=1,
    )

    assert summary.failed == 1
    assert summary.succeeded == 0
    assert actual.read_bytes() == before
    assert "same actual file" in summary.issue_samples[0].error


def test_trim_serial_and_parallel_symlink_results_match(tmp_path):
    source = tmp_path / "source"
    event_dir = source / "20240101000000"
    event_dir.mkdir(parents=True)
    external = tmp_path / "external"
    target = _write_event(external, name="target.sac", npts=901)
    _link(event_dir / "linked.sac", target)
    for index in range(3):
        _write_event(source, name=f"regular_{index}.sac", npts=901)

    serial_out = tmp_path / "serial"
    parallel_out = tmp_path / "parallel"
    serial = event.trim_event_waveforms(
        source,
        serial_out,
        time_window=(0, 60),
        max_workers=1,
    )
    parallel = event.trim_event_waveforms(
        source,
        parallel_out,
        time_window=(0, 60),
        max_workers=3,
    )
    assert serial.total == parallel.total == 4
    assert serial.succeeded == parallel.succeeded == 4
    assert serial.failed == parallel.failed == 0
    assert serial.symlink_input_files == parallel.symlink_input_files == 1
    assert _relative_files(serial_out) == _relative_files(parallel_out)
    for relative in _relative_files(serial_out):
        left = SACTrace.read(str(serial_out / relative))
        right = SACTrace.read(str(parallel_out / relative))
        assert left.npts == right.npts
        np.testing.assert_array_equal(left.data, right.data)
        assert left.b == right.b
