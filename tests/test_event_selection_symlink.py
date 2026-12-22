"""Symlink-aware event selection workflows and file-output contracts."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat

import numpy as np
import obspy
import pytest

from seispy import archive, event
from seispy.event import select_event_waveforms
from seispy.waveform import TraceFilter


def _sac(
    root: Path,
    name: str = "XX.STA..BHZ.event.sac",
    *,
    event_dir: str = "20240101000000",
    **headers,
) -> Path:
    path = root / event_dir / name
    path.parent.mkdir(parents=True, exist_ok=True)
    trace = obspy.Trace(np.arange(100, dtype=np.float32))
    trace.stats.starttime = obspy.UTCDateTime("2024-01-01") + 10
    trace.stats.sampling_rate = 1
    trace.stats.sac = {"b": 10, "o": 0, **headers}
    trace.write(str(path), format="SAC")
    return path


def _link(path: Path, target: Path, *, directory: bool = False) -> None:
    try:
        path.symlink_to(target, target_is_directory=directory)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"symbolic links are unavailable: {exc}")


def _snapshot(root: Path) -> dict[str, tuple]:
    snapshot: dict[str, tuple] = {}
    for path in root.rglob("*"):
        relative = path.relative_to(root).as_posix()
        if path.is_symlink():
            snapshot[relative] = ("link", os.readlink(path))
        elif path.is_file():
            info = path.stat()
            snapshot[relative] = (
                "file",
                path.read_bytes(),
                stat.S_IMODE(info.st_mode),
                info.st_mtime_ns,
            )
    return snapshot


def _result_paths(output: Path) -> set[str]:
    paths: set[str] = set()
    for path in output.rglob("*"):
        relative = path.relative_to(output)
        if relative.parts and relative.parts[0] == "logs":
            continue
        if path.is_symlink() or path.is_file():
            paths.add(relative.as_posix())
    return paths


def test_default_output_mode_is_direct_symlink(tmp_path):
    source = tmp_path / "input"
    source_file = _sac(source, gcarc=40)
    before = _snapshot(source)
    output = tmp_path / "out"

    summary = select_event_waveforms(source, output)

    destination = output / source_file.parent.name / source_file.name
    assert summary.mode == "symlink"
    assert summary.total == summary.succeeded == 1
    assert summary.selected_files == summary.selected_events == 1
    assert summary.symlinks_created == 1
    assert summary.files_copied == summary.copied_bytes == 0
    assert summary.unchanged == summary.conflicts == summary.failed == 0
    assert summary.regular_input_files == 1
    assert summary.symlink_input_files == summary.broken_symlinks == 0
    assert summary.has_issues is False
    assert destination.is_symlink()
    assert not destination.parent.is_symlink()
    assert Path(os.readlink(destination)).is_absolute()
    assert destination.resolve() == source_file.resolve()
    assert destination.read_bytes() == source_file.read_bytes()
    assert summary.report_path is not None and summary.report_path.is_file()
    assert summary.log_path is not None and summary.log_path.is_file()
    assert summary.duration_seconds >= 0
    assert summary.scan_seconds >= 0
    assert summary.selection_seconds >= 0
    assert summary.materialization_seconds >= 0
    assert before == _snapshot(source)


@pytest.mark.parametrize("input_kind", ["regular", "symlink_chain"])
@pytest.mark.parametrize("mode", ["symlink", "copy"])
def test_four_input_output_mode_combinations(tmp_path, input_kind, mode):
    source = tmp_path / "input"
    visible_name = "XX.STA..BHZ.event.sac"
    event_dir = "20240101000000"
    if input_kind == "regular":
        source_file = _sac(source, visible_name, event_dir=event_dir, gcarc=40)
        actual = source_file
    else:
        actual = tmp_path / "actual" / "original-file-name.bin"
        actual.parent.mkdir(parents=True)
        actual_file = _sac(actual.parent, actual.name, event_dir=".", gcarc=40)
        assert actual_file == actual
        middle = tmp_path / "middle.sac"
        _link(middle, actual)
        source_file = source / event_dir / visible_name
        source_file.parent.mkdir(parents=True)
        _link(source_file, middle)
    actual.chmod(0o640)
    os.utime(actual, (1_700_000_000, 1_700_000_000))
    before = actual.read_bytes()
    output = tmp_path / "out"

    summary = select_event_waveforms(source, output, mode=mode)

    destination = output / event_dir / visible_name
    assert summary.selected_files == summary.succeeded == 1
    assert summary.selected_events == 1
    assert summary.failed == summary.skipped == 0
    assert summary.mode == mode
    assert destination.name == visible_name
    assert destination.parent.name == event_dir
    assert summary.regular_input_files == int(input_kind == "regular")
    assert summary.symlink_input_files == int(input_kind == "symlink_chain")
    if mode == "symlink":
        assert destination.is_symlink()
        assert os.readlink(destination) == str(actual.resolve())
        assert summary.symlinks_created == 1
        assert summary.files_copied == summary.copied_bytes == 0
    else:
        assert not destination.is_symlink()
        assert destination.is_file()
        assert destination.read_bytes() == before
        assert destination.stat().st_mtime_ns == actual.stat().st_mtime_ns
        assert stat.S_IMODE(destination.stat().st_mode) == 0o640
        assert summary.files_copied == 1
        assert summary.symlinks_created == 0
        assert summary.copied_bytes == actual.stat().st_size
        destination.write_bytes(b"changed")
        assert actual.read_bytes() == before


def test_directory_symlinks_are_not_traversed(tmp_path):
    source = tmp_path / "input"
    good = _sac(source, "good.sac", gcarc=40)
    external = tmp_path / "external"
    external_file = _sac(external, "external.sac", gcarc=40)
    _link(source / "linked_events", external, directory=True)
    _link(source / "fake.sac", external, directory=True)

    output = tmp_path / "out"
    summary = select_event_waveforms(source, output, pattern="*.sac")

    assert summary.total == summary.selected_files == summary.succeeded == 1
    assert _result_paths(output) == {f"{good.parent.name}/{good.name}"}
    assert not (output / "linked_events").exists()
    assert not (output / "fake.sac").exists()
    assert external_file.exists()


def test_broken_and_looping_source_symlinks_are_failures(tmp_path):
    source = tmp_path / "input"
    good = _sac(source, "good.sac")
    _link(source / good.parent.name / "broken.sac", tmp_path / "missing.sac")
    loop_a = source / good.parent.name / "loop_a.sac"
    loop_b = source / good.parent.name / "loop_b.sac"
    _link(loop_a, loop_b)
    _link(loop_b, loop_a)
    output = tmp_path / "out"

    summary = select_event_waveforms(source, output)

    assert summary.total == 4
    assert summary.succeeded == 1
    assert summary.failed == 3
    assert summary.skipped == 0
    assert summary.selected_files == summary.selected_events == 1
    assert summary.regular_input_files == 1
    assert summary.symlink_input_files == 3
    assert summary.broken_symlinks == 3
    assert summary.error_counts == {"broken_source_symlink": 3}
    assert {issue.source.name for issue in summary.issue_samples} == {
        "broken.sac",
        "loop_a.sac",
        "loop_b.sac",
    }
    assert all(
        issue.reason_code == "broken_source_symlink" for issue in summary.issue_samples
    )
    assert summary.has_issues and not summary.ok
    assert _result_paths(output) == {f"{good.parent.name}/{good.name}"}
    assert not (output / good.parent.name / "broken.sac").exists()


def test_logical_link_name_controls_pattern_and_output_path(tmp_path):
    source = tmp_path / "input"
    actual = tmp_path / "stored" / "different-original-name.dat"
    actual.parent.mkdir(parents=True)
    _sac(actual.parent, actual.name, event_dir=".", gcarc=40)
    visible = source / "20240101000000" / "VISIBLE.BHZ.sac"
    visible.parent.mkdir(parents=True)
    _link(visible, actual)
    output = tmp_path / "out"

    selected = select_event_waveforms(source, output, pattern="VISIBLE*.sac")
    assert selected.total == selected.succeeded == 1
    destination = output / "20240101000000" / "VISIBLE.BHZ.sac"
    assert destination.is_symlink()
    assert destination.resolve() == actual.resolve()
    assert destination.name == "VISIBLE.BHZ.sac"
    assert destination.parent.name == "20240101000000"

    other = select_event_waveforms(source, tmp_path / "out_other", pattern="*.dat")
    assert other.total == 0
    assert _result_paths(tmp_path / "out_other") == set()


def test_regular_and_linked_inputs_select_the_same_logical_files(tmp_path):
    regular_source = tmp_path / "regular_input"
    linked_source = tmp_path / "linked_input"
    regular_file = _sac(regular_source, "same.sac", gcarc=40)
    actual = tmp_path / "outside" / "original.dat"
    actual.parent.mkdir(parents=True)
    _sac(actual.parent, actual.name, event_dir=".", gcarc=40)
    linked_file = linked_source / regular_file.parent.name / "same.sac"
    linked_file.parent.mkdir(parents=True)
    _link(linked_file, actual)

    regular = select_event_waveforms(regular_source, tmp_path / "regular_out")
    linked = select_event_waveforms(linked_source, tmp_path / "linked_out")
    for field in (
        "total",
        "succeeded",
        "skipped",
        "failed",
        "selected_files",
        "selected_events",
        "skipped_by_reason",
    ):
        assert getattr(regular, field) == getattr(linked, field)
    assert _result_paths(tmp_path / "regular_out") == _result_paths(
        tmp_path / "linked_out"
    )
    assert (
        tmp_path / "linked_out" / linked_file.parent.name / linked_file.name
    ).resolve() == actual.resolve()
    assert (
        tmp_path / "regular_out" / regular_file.parent.name / regular_file.name
    ).resolve() == regular_file.resolve()


def test_symlink_rerun_is_unchanged_and_report_is_not_a_leftover(tmp_path):
    source = tmp_path / "input"
    source_file = _sac(source)
    output = tmp_path / "out"
    first = select_event_waveforms(source, output)
    destination = output / source_file.parent.name / source_file.name
    before = os.lstat(destination)

    second = select_event_waveforms(source, output)

    after = os.lstat(destination)
    assert first.symlinks_created == 1
    assert second.succeeded == 1
    assert second.unchanged == 1
    assert second.symlinks_created == 0
    assert second.conflicts == second.skipped == second.failed == 0
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns
    assert second.report_path.is_file()
    assert second.log_path.is_file()

    overwritten = select_event_waveforms(source, output, on_conflict="overwrite")
    assert overwritten.unchanged == 1
    assert overwritten.symlinks_created == 0
    assert overwritten.conflicts == 0

    destination.unlink()
    relative_target = os.path.relpath(source_file.resolve(), destination.parent)
    _link(destination, Path(relative_target))
    relative = select_event_waveforms(source, output)
    assert relative.unchanged == 1
    assert relative.symlinks_created == 0
    assert relative.conflicts == 0


def test_copy_rerun_content_comparison_and_conflicts(tmp_path):
    source = tmp_path / "input"
    source_file = _sac(source)
    output = tmp_path / "out"
    first = select_event_waveforms(source, output, mode="copy")
    destination = output / source_file.parent.name / source_file.name
    before = destination.stat()

    second = select_event_waveforms(source, output, mode="copy")
    after = destination.stat()
    assert first.files_copied == 1
    assert second.succeeded == second.unchanged == 1
    assert second.files_copied == second.copied_bytes == 0
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns

    original = destination.read_bytes()
    destination.write_bytes(b"x" * len(original))
    with pytest.raises(ValueError, match="conflict"):
        select_event_waveforms(source, output, mode="copy")
    assert destination.read_bytes() == b"x" * len(original)
    skipped = select_event_waveforms(source, output, mode="copy", on_conflict="skip")
    assert skipped.skipped == 1
    assert skipped.skipped_by_reason["conflict"] == 1
    assert skipped.conflicts == 1
    assert skipped.succeeded == 0
    assert destination.read_bytes() == b"x" * len(original)
    replaced = select_event_waveforms(
        source, output, mode="copy", on_conflict="overwrite"
    )
    assert replaced.succeeded == 1
    assert replaced.files_copied == 1
    assert replaced.conflicts == 1
    assert destination.read_bytes() == original


def test_error_conflict_aborts_before_writing_other_targets(tmp_path):
    source = tmp_path / "input"
    conflict = _sac(source, "conflict.sac", event_dir="20240101000000")
    other = _sac(source, "other.sac", event_dir="20240102000000")
    output = tmp_path / "out"
    destination = output / conflict.parent.name / conflict.name
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"existing")

    with pytest.raises(ValueError, match="conflict"):
        select_event_waveforms(source, output)
    assert destination.read_bytes() == b"existing"
    assert not (output / other.parent.name / other.name).exists()
    assert not (output / "logs").exists()


@pytest.mark.parametrize("mode", ["symlink", "copy"])
def test_overwrite_replaces_destination_link_not_its_target(tmp_path, mode):
    source = tmp_path / "input"
    source_file = _sac(source)
    victim = tmp_path / "victim.dat"
    victim.write_bytes(b"victim")
    output = tmp_path / "out"
    destination = output / source_file.parent.name / source_file.name
    destination.parent.mkdir(parents=True)
    _link(destination, victim)

    summary = select_event_waveforms(source, output, mode=mode, on_conflict="overwrite")

    assert summary.succeeded == 1
    assert summary.conflicts == 1
    assert victim.read_bytes() == b"victim"
    if mode == "symlink":
        assert destination.is_symlink()
        assert destination.resolve() == source_file.resolve()
        assert summary.symlinks_created == 1
    else:
        assert not destination.is_symlink()
        assert destination.read_bytes() == source_file.read_bytes()
        assert summary.files_copied == 1
    assert source_file.read_bytes() != b"victim"


def test_duplicate_destination_order_is_deterministic_in_parallel(tmp_path):
    source_a = tmp_path / "input_a"
    source_b = tmp_path / "input_b"
    first = _sac(source_a, "same.sac", gcarc=40)
    second = _sac(source_b, "same.sac", gcarc=40)

    for workers in (1, 4):
        skipped = select_event_waveforms(
            [source_a, source_b],
            tmp_path / f"skip_{workers}",
            on_conflict="skip",
            max_workers=workers,
        )
        assert (skipped.succeeded, skipped.skipped, skipped.conflicts) == (
            1,
            1,
            1,
        )
        assert (
            tmp_path / f"skip_{workers}" / first.parent.name / first.name
        ).resolve() == first.resolve()
        overwritten = select_event_waveforms(
            [source_a, source_b],
            tmp_path / f"overwrite_{workers}",
            on_conflict="overwrite",
            max_workers=workers,
        )
        assert (overwritten.succeeded, overwritten.skipped) == (1, 1)
        assert (
            tmp_path / f"overwrite_{workers}" / second.parent.name / second.name
        ).resolve() == second.resolve()


def test_existing_output_structural_and_symlink_escape_conflicts(tmp_path):
    source = tmp_path / "input"
    source_file = _sac(source)
    expected_dir = source_file.parent.name
    relative = source_file.name

    output_dir_case = tmp_path / "out_dir"
    (output_dir_case / expected_dir / relative).mkdir(parents=True)
    sentinel = output_dir_case / expected_dir / relative / "keep"
    sentinel.write_text("keep", encoding="utf-8")
    with pytest.raises(ValueError, match="structural"):
        select_event_waveforms(source, output_dir_case, on_conflict="overwrite")
    assert sentinel.read_text() == "keep"

    output_file_case = tmp_path / "out_file"
    output_file_case.mkdir()
    blocker = output_file_case / expected_dir
    blocker.write_text("blocker", encoding="utf-8")
    with pytest.raises(ValueError, match="structural"):
        select_event_waveforms(source, output_file_case)
    assert blocker.read_text() == "blocker"

    output_escape = tmp_path / "out_escape"
    outside = tmp_path / "outside"
    outside.mkdir()
    (output_escape).mkdir()
    _link(output_escape / expected_dir, outside, directory=True)
    with pytest.raises(ValueError, match="symlink"):
        select_event_waveforms(source, output_escape)
    assert list(outside.rglob("*")) == []


def test_leftover_detection_and_incremental_inputs(tmp_path):
    source = tmp_path / "input"
    event_a = _sac(source, "a.sac", event_dir="20240101000000", gcarc=40)
    event_b = _sac(source, "b.sac", event_dir="20240102000000", gcarc=70)
    new_source = tmp_path / "new_input"
    event_c = _sac(new_source, "c.sac", event_dir="20240103000000", gcarc=45)
    output = tmp_path / "out"

    first = select_event_waveforms(source, output, distance_deg=(30, 50))
    assert first.selected_files == 1
    assert _result_paths(output) == {f"{event_a.parent.name}/{event_a.name}"}
    repeated = select_event_waveforms(source, output, distance_deg=(30, 50))
    assert repeated.unchanged == 1
    assert repeated.conflicts == 0

    incremental = select_event_waveforms(
        [source, new_source], output, distance_deg=(30, 50)
    )
    assert incremental.selected_files == 2
    assert incremental.succeeded == 2
    assert incremental.unchanged == 1
    assert incremental.symlinks_created == 1
    assert incremental.conflicts == 0
    assert _result_paths(output) == {
        f"{event_a.parent.name}/{event_a.name}",
        f"{event_c.parent.name}/{event_c.name}",
    }

    with pytest.raises(ValueError, match="leftover"):
        select_event_waveforms([source, new_source], output, distance_deg=(60, 80))
    assert _result_paths(output) == {
        f"{event_a.parent.name}/{event_a.name}",
        f"{event_c.parent.name}/{event_c.name}",
    }
    assert event_b.exists()


def test_overlapping_source_and_output_paths_are_rejected(tmp_path):
    source = tmp_path / "input"
    _sac(source)
    for output in (source, source / "out", tmp_path):
        with pytest.raises(ValueError, match="separate"):
            select_event_waveforms(source, output)

    alias = tmp_path / "alias"
    _link(alias, source, directory=True)
    with pytest.raises(ValueError, match="separate"):
        select_event_waveforms(source, alias / "out")


def test_parallel_serial_consistency_with_mixed_sources(tmp_path):
    source = tmp_path / "input"
    regular = _sac(source, "regular.sac", event_dir="20240101000000", gcarc=40)
    linked = source / regular.parent.name / "linked.sac"
    actual = tmp_path / "outside" / "actual.sac"
    actual.parent.mkdir(parents=True)
    _sac(actual.parent, actual.name, event_dir=".", gcarc=40)
    _link(linked, actual)
    _sac(source, "skipped.sac", event_dir="20240102000000", gcarc=80)
    _link(source / regular.parent.name / "broken.sac", tmp_path / "missing")

    serial = select_event_waveforms(
        source,
        tmp_path / "serial",
        distance_deg=(0, 50),
        max_workers=1,
    )
    parallel = select_event_waveforms(
        source,
        tmp_path / "parallel",
        distance_deg=(0, 50),
        max_workers=4,
    )
    assert _result_paths(tmp_path / "serial") == _result_paths(tmp_path / "parallel")
    fields = (
        "total",
        "succeeded",
        "skipped",
        "failed",
        "selected_files",
        "selected_events",
        "symlinks_created",
        "files_copied",
        "copied_bytes",
        "unchanged",
        "conflicts",
        "skipped_by_reason",
        "error_counts",
    )
    assert [getattr(serial, field) for field in fields] == [
        getattr(parallel, field) for field in fields
    ]
    assert [issue.source.name for issue in serial.issue_samples] == [
        issue.source.name for issue in parallel.issue_samples
    ]
    for relative in _result_paths(tmp_path / "serial"):
        assert (tmp_path / "serial" / relative).read_bytes() == (
            tmp_path / "parallel" / relative
        ).read_bytes()


def test_source_and_destination_that_are_the_same_file_are_rejected(tmp_path):
    source = tmp_path / "input"
    output = tmp_path / "out"
    output_file = _sac(output, "same.sac", event_dir="20240101000000")
    link = source / "20240101000000" / "same.sac"
    link.parent.mkdir(parents=True)
    _link(link, output_file)
    before = output_file.read_bytes()

    with pytest.raises(ValueError, match="same file"):
        select_event_waveforms(source, output)
    assert output_file.read_bytes() == before
    assert output_file.is_file() and not output_file.is_symlink()


def test_run_artifact_symlink_escape_is_rejected(tmp_path):
    source = tmp_path / "input"
    _sac(source)
    output = tmp_path / "out"
    output.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _link(output / "logs", outside, directory=True)

    with pytest.raises(ValueError, match="symlink"):
        select_event_waveforms(source, output)
    assert list(outside.rglob("*")) == []


def test_error_csv_and_run_artifacts_are_not_leftovers(tmp_path):
    source = tmp_path / "input"
    good = _sac(source)
    bad = source / good.parent.name / "bad.txt"
    bad.write_text("not a SAC file", encoding="utf-8")
    output = tmp_path / "out"
    report = output / "selection-errors.csv"
    first = select_event_waveforms(source, output, pattern="*", errors_csv=report)
    assert first.succeeded == 1
    assert first.failed == 1
    assert report.is_file()
    second = select_event_waveforms(source, output, pattern="*", errors_csv=report)
    assert second.unchanged == 1
    assert second.failed == 1
    assert second.conflicts == 0


def test_parallel_failure_is_isolated_and_reported(tmp_path, monkeypatch):
    source = tmp_path / "input"
    paths = {
        index: _sac(source, f"file_{index}.sac", event_dir=f"2024010{index}000000")
        for index in range(4)
    }
    original_copy2 = shutil.copy2

    def flaky_copy2(source_path, destination, *args, **kwargs):
        if Path(source_path).name == "file_2.sac":
            Path(destination).write_bytes(b"partial")
            raise OSError("disk full")
        return original_copy2(source_path, destination, *args, **kwargs)

    monkeypatch.setattr("seispy._file_operations.shutil.copy2", flaky_copy2)
    output = tmp_path / "out"
    summary = select_event_waveforms(source, output, mode="copy", max_workers=4)

    assert summary.total == 4
    assert summary.succeeded == 3
    assert summary.failed == 1
    assert summary.files_copied == 3
    assert summary.copied_bytes == sum(
        path.stat().st_size for index, path in paths.items() if index != 2
    )
    assert summary.error_counts == {"copy_failed": 1}
    assert summary.issue_samples[0].source.name == "file_2.sac"
    assert "OSError" in summary.issue_samples[0].error
    assert _result_paths(output) == {
        f"{path.parent.name}/{path.name}" for index, path in paths.items() if index != 2
    }
    assert not (output / paths[2].parent.name / paths[2].name).exists()


def test_symlink_failure_does_not_fall_back_to_copy(tmp_path, monkeypatch):
    source = tmp_path / "input"
    source_file = _sac(source)

    def fail(*args, **kwargs):
        raise PermissionError("symlink creation denied")

    monkeypatch.setattr("seispy._file_operations.os.symlink", fail)
    summary = select_event_waveforms(source, tmp_path / "out")

    assert summary.failed == 1
    assert summary.succeeded == 0
    assert summary.symlinks_created == 0
    assert summary.files_copied == 0
    assert summary.error_counts == {"symlink_failed": 1}
    destination = tmp_path / "out" / source_file.parent.name / source_file.name
    assert not destination.exists()
    assert not destination.is_symlink()


def test_error_samples_are_bounded_and_ordering_deterministic(tmp_path):
    source = tmp_path / "input"
    good = _sac(source, "good.sac")
    for name in ("a.sac", "b.sac", "c.sac", "d.sac"):
        _link(source / good.parent.name / name, tmp_path / f"missing-{name}")
    serial = select_event_waveforms(
        source, tmp_path / "serial", max_workers=1, max_error_samples=2
    )
    parallel = select_event_waveforms(
        source, tmp_path / "parallel", max_workers=4, max_error_samples=2
    )
    for summary in (serial, parallel):
        assert summary.failed == 4
        assert summary.error_counts == {"broken_source_symlink": 4}
        assert [issue.source.name for issue in summary.issue_samples] == [
            "a.sac",
            "b.sac",
        ]
    zero = select_event_waveforms(source, tmp_path / "zero", max_error_samples=0)
    assert zero.issue_samples == ()
    assert zero.error_counts == {"broken_source_symlink": 4}


def test_report_log_and_summary_fields(tmp_path):
    source = tmp_path / "input"
    source_file = _sac(source, gcarc=40)
    output = tmp_path / "out"
    summary = select_event_waveforms(
        source, output, mode="symlink", distance_deg=(30, 50)
    )
    data = json.loads(summary.report_path.read_text(encoding="utf-8"))
    log_text = summary.log_path.read_text(encoding="utf-8")
    assert data["run_id"] == summary.run_id
    assert data["status"] == "completed"
    assert data["total"] == summary.total == 1
    assert data["succeeded"] == summary.succeeded == 1
    assert data["skipped"] == summary.skipped == 0
    assert data["failed"] == summary.failed == 0
    assert data["selected_files"] == summary.selected_files == 1
    assert data["selected_events"] == summary.selected_events == 1
    assert data["symlinks_created"] == summary.symlinks_created == 1
    assert data["files_copied"] == summary.files_copied == 0
    assert data["copied_bytes"] == summary.copied_bytes == 0
    assert data["unchanged"] == summary.unchanged == 0
    assert data["conflicts"] == summary.conflicts == 0
    assert data["mode"] == "symlink"
    assert data["on_conflict"] == "error"
    assert data["regular_input_files"] == summary.regular_input_files == 1
    assert data["symlink_input_files"] == summary.symlink_input_files == 0
    assert data["broken_symlinks"] == summary.broken_symlinks == 0
    assert data["error_counts"] == {}
    assert data["skipped_by_reason"]["distance"] == 0
    assert data["issue_samples"] == []
    assert data["output_dir"] == str(output.resolve())
    assert data["output_path"] == str(output.resolve())
    assert data["src_path"] == str(source.resolve())
    assert data["report_path"] == str(summary.report_path)
    assert data["log_path"] == str(summary.log_path)
    assert data["duration_seconds"] >= 0
    assert "run_id=" in log_text
    assert "planned total=1" in log_text
    assert source_file.exists()

    other = select_event_waveforms(
        source, tmp_path / "no_artifacts", save_report=False, save_log=False
    )
    assert other.report_path is None
    assert other.log_path is None
    assert not (tmp_path / "no_artifacts" / "logs").exists()
    assert (
        tmp_path / "no_artifacts" / source_file.parent.name / source_file.name
    ).is_symlink()


def test_new_option_validation_and_serial_without_thread_pool(tmp_path, monkeypatch):
    source = tmp_path / "input"
    _sac(source, gcarc=40)
    output = tmp_path / "out"
    with pytest.raises(ValueError, match="mode"):
        select_event_waveforms(source, output, mode="hardlink")
    with pytest.raises(ValueError, match="on_conflict"):
        select_event_waveforms(source, output, on_conflict="replace")
    with pytest.raises(TypeError, match="overwrite"):
        select_event_waveforms(source, output, overwrite=True)
    for workers in (0, -1, True, "2"):
        with pytest.raises(ValueError, match="max_workers"):
            select_event_waveforms(source, output, max_workers=workers)
    for samples in (-1, True, 1.5):
        with pytest.raises(ValueError, match="max_error_samples"):
            select_event_waveforms(source, output, max_error_samples=samples)

    def forbidden(*args, **kwargs):
        raise AssertionError("ThreadPoolExecutor should not be used")

    monkeypatch.setattr("seispy._file_operations.ThreadPoolExecutor", forbidden)
    summary = select_event_waveforms(
        source, tmp_path / "serial", max_workers=1, distance_deg=(0, 50)
    )
    assert summary.succeeded == 1


def test_end_to_end_consolidate_then_select_symlink_and_copy(tmp_path):
    net1 = tmp_path / "net1" / "events_deconvolved"
    net2 = tmp_path / "net2" / "events_deconvolved"
    file1 = _sac(
        net1,
        "N1.AAA.BHZ.sac",
        event_dir="20240101000000",
        gcarc=40,
    )
    file2 = _sac(
        net1,
        "N1.AAA.BHZ.sac",
        event_dir="20240102000000",
        gcarc=40,
    )
    file3 = _sac(
        net2,
        "N2.BBB.BHZ.sac",
        event_dir="20240101000000",
        gcarc=50,
    )
    originals = [file1, file2, file3]
    before = [_snapshot(path.parent.parent) for path in originals]

    events = tmp_path / "events"
    consolidated = archive.consolidate_directories(
        [net1, net2], events, pattern="*.sac", mode="symlink"
    )
    assert consolidated.succeeded == 3
    assert (events / "20240101000000" / "N1.AAA.BHZ.sac").is_symlink()
    assert (events / "20240101000000" / "N2.BBB.BHZ.sac").is_symlink()
    assert (events / "20240102000000" / "N1.AAA.BHZ.sac").is_symlink()

    symlink_out = tmp_path / "events_selected_symlink"
    copy_out = tmp_path / "events_selected_copy"
    selected_symlink = select_event_waveforms(
        events,
        symlink_out,
        pattern="*.BHZ.sac",
        distance_deg=(0, 60),
        mode="symlink",
        max_workers=4,
    )
    selected_copy = select_event_waveforms(
        events,
        copy_out,
        pattern="*.BHZ.sac",
        distance_deg=(0, 60),
        mode="copy",
        max_workers=4,
    )
    assert selected_symlink.selected_files == selected_copy.selected_files == 3
    assert selected_symlink.selected_events == selected_copy.selected_events == 2
    assert _result_paths(symlink_out) == _result_paths(copy_out)
    for relative in _result_paths(symlink_out):
        source = events / relative
        symlink_destination = symlink_out / relative
        copy_destination = copy_out / relative
        assert symlink_destination.is_symlink()
        assert copy_destination.is_file() and not copy_destination.is_symlink()
        assert (
            symlink_destination.read_bytes()
            == copy_destination.read_bytes()
            == source.read_bytes()
        )
        assert os.readlink(symlink_destination) == str(source.resolve())
        assert Path(os.readlink(symlink_destination)).is_absolute()
    assert selected_symlink.symlinks_created == 3
    assert selected_symlink.files_copied == selected_symlink.copied_bytes == 0
    assert selected_copy.files_copied == 3
    assert selected_copy.copied_bytes == sum(path.stat().st_size for path in originals)
    assert selected_copy.symlinks_created == 0

    shutil.rmtree(events)
    for relative in _result_paths(symlink_out):
        assert (symlink_out / relative).exists()
        assert (symlink_out / relative).read_bytes() == (
            copy_out / relative
        ).read_bytes()
    assert [_snapshot(path.parent.parent) for path in originals] == before


def test_different_filters_build_independent_direct_datasets(tmp_path):
    source = tmp_path / "events_original"
    shallow = _sac(source, "shallow.sac", event_dir="20240101000000", gcarc=30, evdp=10)
    deep = _sac(source, "deep.sac", event_dir="20240102000000", gcarc=80, evdp=40)
    tpwt_out = tmp_path / "events_selected_tpwt"
    fft_out = tmp_path / "events_selected_fft"

    tpwt = select_event_waveforms(
        source, tpwt_out, distance_deg=(0, 50), mode="symlink"
    )
    fft = select_event_waveforms(
        source, fft_out, distance_deg=(60, 100), mode="symlink"
    )
    assert tpwt.selected_files == fft.selected_files == 1
    assert _result_paths(tpwt_out) == {f"{shallow.parent.name}/{shallow.name}"}
    assert _result_paths(fft_out) == {f"{deep.parent.name}/{deep.name}"}
    for selected, original in ((tpwt_out, shallow), (fft_out, deep)):
        destination = selected / original.parent.name / original.name
        assert destination.is_symlink()
        assert os.readlink(destination) == str(original.resolve())
    assert not tpwt_out.is_relative_to(fft_out)
    assert not fft_out.is_relative_to(tpwt_out)
