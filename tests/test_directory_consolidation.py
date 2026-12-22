"""Public contracts for generic relative-path directory consolidation."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat

import pytest

from seispy import archive


def _write_tree(root: Path, files: dict[str, str]) -> None:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


def _data_entries(root: Path) -> dict[str, str]:
    """Describe only consolidated data paths, excluding batch artifacts."""
    entries: dict[str, str] = {}
    for path in root.rglob("*"):
        relative = path.relative_to(root)
        if relative.parts and relative.parts[0] == "logs":
            continue
        if path.is_symlink():
            entries[relative.as_posix()] = "symlink"
        elif path.is_dir():
            entries[relative.as_posix()] = "directory"
        else:
            entries[relative.as_posix()] = "file"
    return entries


def _data_files(root: Path) -> set[str]:
    return {
        name
        for name, kind in _data_entries(root).items()
        if kind in {"file", "symlink"}
    }


def _make_symlink(link: Path, target: Path, *, directory: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"symbolic links are unavailable: {exc}")


def _source_snapshot(root: Path) -> dict[str, tuple]:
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


def test_basic_merge_uses_relative_paths_and_reals_directories(tmp_path):
    source_a = tmp_path / "source_a"
    source_b = tmp_path / "source_b"
    _write_tree(
        source_a,
        {
            "group1/a.dat": "A",
            "group1/b.dat": "B",
            "group2/c.dat": "C",
            "root.txt": "ROOT",
        },
    )
    _write_tree(
        source_b,
        {"group1/d.dat": "D", "group3/e.dat": "E", "direct.bin": "BIN"},
    )
    (source_a / "unused" / "nested").mkdir(parents=True)
    (source_b / "also-empty").mkdir()
    output = tmp_path / "consolidated"
    before = _source_snapshot(source_a) | _source_snapshot(source_b)

    summary = archive.consolidate_directories([source_a, source_b], output)

    assert isinstance(summary, archive.ConsolidateDirectoriesSummary)
    assert summary.status == "completed"
    assert summary.ok and not summary.has_issues
    assert summary.mode == "symlink"
    assert summary.pattern == "*"
    assert summary.on_conflict == "error"
    assert summary.source_dir_count == 2
    assert summary.source_dirs == (source_a.resolve(), source_b.resolve())
    assert summary.scanned_files == 7
    assert summary.matched_files == 7
    assert summary.unique_destinations == 7
    assert summary.total == summary.succeeded == 7
    assert summary.skipped == summary.failed == 0
    assert summary.symlinks_created == 7
    assert summary.files_copied == summary.unchanged == summary.conflicts == 0
    assert summary.error_counts == {}
    assert summary.issue_samples == ()
    assert summary.output_dir == summary.output_path == output.resolve()
    assert summary.src_path is None
    assert summary.duration_seconds >= 0
    assert summary.report_path is not None and summary.report_path.is_file()
    assert summary.log_path is not None and summary.log_path.is_file()

    assert _data_entries(output) == {
        "group1": "directory",
        "group1/a.dat": "symlink",
        "group1/b.dat": "symlink",
        "group1/d.dat": "symlink",
        "group2": "directory",
        "group2/c.dat": "symlink",
        "group3": "directory",
        "group3/e.dat": "symlink",
        "root.txt": "symlink",
        "direct.bin": "symlink",
    }
    sources = {
        "group1/a.dat": source_a / "group1/a.dat",
        "group1/b.dat": source_a / "group1/b.dat",
        "group2/c.dat": source_a / "group2/c.dat",
        "root.txt": source_a / "root.txt",
        "group1/d.dat": source_b / "group1/d.dat",
        "group3/e.dat": source_b / "group3/e.dat",
        "direct.bin": source_b / "direct.bin",
    }
    for relative, source in sources.items():
        destination = output / relative
        assert destination.is_symlink()
        assert Path(os.readlink(destination)).is_absolute()
        assert destination.resolve() == source.resolve()
        assert destination.read_text(encoding="utf-8") == source.read_text()
    assert not (output / "source_a").exists()
    assert not (output / "unused").exists()
    assert not (output / "also-empty").exists()
    assert before == _source_snapshot(source_a) | _source_snapshot(source_b)


def test_event_waveform_example_uses_only_generic_relative_merge(tmp_path):
    net1 = tmp_path / "net1/events_deconvolved"
    net2 = tmp_path / "net2/events_corrected"
    net3 = tmp_path / "net3/events"
    _write_tree(
        net1,
        {
            "20200101083000/N1.AAA.BHZ.sac": "N1a",
            "20200102123000/N1.AAA.BHZ.sac": "N1b",
            "20200101083000/README.txt": "not a waveform",
        },
    )
    _write_tree(net2, {"20200101083000/N2.BBB.BHZ.sac": "N2"})
    _write_tree(net3, {"20200101083000/N3.CCC.BHZ.sac": "N3"})
    output = tmp_path / "events"

    summary = archive.consolidate_directories(
        [net1, net2, net3], output, pattern="*.sac"
    )

    assert summary.scanned_files == 5
    assert summary.matched_files == summary.unique_destinations == 4
    assert summary.succeeded == 4
    assert summary.failed == summary.skipped == 0
    assert _data_files(output) == {
        "20200101083000/N1.AAA.BHZ.sac",
        "20200101083000/N2.BBB.BHZ.sac",
        "20200101083000/N3.CCC.BHZ.sac",
        "20200102123000/N1.AAA.BHZ.sac",
    }
    assert not (output / "20200101083000/README.txt").exists()


def test_pattern_semantics_include_hidden_files_and_relative_suffixes(tmp_path):
    source = tmp_path / "source"
    _write_tree(
        source,
        {
            "root.sac": "1",
            "sub/b.sac": "2",
            "sub/deep/c.sac": "3",
            "sub/notes.txt": "4",
            ".hidden.dat": "5",
            "group1/x.dat": "6",
            "deep/group1/y.dat": "7",
            "root.dat": "8",
        },
    )
    patterns = {
        "*": 8,
        "*.sac": 3,
        "group1/*.dat": 2,
        "**/*.dat": 4,
        "sub/*.sac": 1,
        "*.txt": 1,
        ".hidden.*": 1,
        "does-not-match.*": 0,
    }
    for index, (pattern, expected) in enumerate(patterns.items()):
        output = tmp_path / f"out_{index}"
        summary = archive.consolidate_directories([source], output, pattern=pattern)
        assert summary.matched_files == expected, pattern
        assert summary.succeeded == expected, pattern
        assert len(_data_files(output)) == expected, pattern


def test_no_match_and_empty_directories_create_only_output_root(tmp_path):
    source = tmp_path / "empty"
    (source / "nested/empty").mkdir(parents=True)
    output = tmp_path / "out_empty"

    summary = archive.consolidate_directories([source], output)

    assert summary.scanned_files == summary.matched_files == 0
    assert summary.unique_destinations == summary.total == 0
    assert summary.succeeded == summary.skipped == summary.failed == 0
    assert summary.unchanged == summary.conflicts == 0
    assert summary.ok
    assert output.is_dir()
    assert _data_entries(output) == {}
    assert summary.report_path is not None
    assert summary.report_path.is_file()

    source2 = tmp_path / "nomatch"
    _write_tree(source2, {"a.dat": "A"})
    output2 = tmp_path / "out_nomatch"
    summary2 = archive.consolidate_directories([source2], output2, pattern="*.sac")
    assert summary2.scanned_files == 1
    assert summary2.matched_files == 0
    assert summary2.succeeded == 0
    assert output2.is_dir()
    assert _data_entries(output2) == {}


@pytest.mark.parametrize("kind", ["list", "tuple", "generator", "glob"])
def test_source_root_iterable_kinds(tmp_path, kind):
    inputs = tmp_path / "inputs"
    source_a = inputs / "a"
    source_b = inputs / "b"
    _write_tree(source_a, {"a.dat": "A"})
    _write_tree(source_b, {"b.dat": "B"})
    if kind == "list":
        src_dirs = [source_a, source_b]
    elif kind == "tuple":
        src_dirs = (source_a, source_b)
    elif kind == "generator":

        def generate():
            yield from (source_a, source_b)

        src_dirs = generate()
    else:
        src_dirs = inputs.glob("*")
    summary = archive.consolidate_directories(src_dirs, tmp_path / "out")
    assert summary.source_dir_count == 2
    assert summary.matched_files == summary.succeeded == 2
    assert _data_files(tmp_path / "out") == {"a.dat", "b.dat"}


def test_generator_is_consumed_once_and_duplicate_roots_are_normalized(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    _write_tree(source_a, {"a.dat": "A"})
    _write_tree(source_b, {"b.dat": "B"})
    yielded: list[Path] = []

    def generate():
        for item in (source_a, source_a, Path(str(source_a) + "/."), source_b):
            yielded.append(item)
            yield item

    summary = archive.consolidate_directories(generate(), tmp_path / "out")
    assert len(yielded) == 4
    assert summary.source_dir_count == 2
    assert summary.source_dirs == (source_a.resolve(), source_b.resolve())
    assert summary.matched_files == 2
    assert summary.succeeded == 2

    alias = tmp_path / "alias"
    _make_symlink(alias, source_a, directory=True)
    output2 = tmp_path / "out_alias"
    summary2 = archive.consolidate_directories([source_a, alias, source_b], output2)
    assert summary2.source_dir_count == 2
    assert summary2.matched_files == 2
    assert summary2.succeeded == 2


def test_invalid_inputs_and_options_are_rejected(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.dat").write_text("data", encoding="utf-8")
    output = tmp_path / "out"

    with pytest.raises(TypeError, match="iterable"):
        archive.consolidate_directories(str(source), output)
    with pytest.raises(TypeError, match="iterable"):
        archive.consolidate_directories(source, output)
    with pytest.raises(TypeError):
        archive.consolidate_directories(123, output)
    with pytest.raises(TypeError):
        archive.consolidate_directories([source, 123], output)
    with pytest.raises(ValueError, match="empty"):
        archive.consolidate_directories([], output)
    with pytest.raises(ValueError, match="empty"):
        archive.consolidate_directories(iter(()), output)
    with pytest.raises(FileNotFoundError):
        archive.consolidate_directories([tmp_path / "missing"], output)
    with pytest.raises(NotADirectoryError):
        archive.consolidate_directories([source / "file.dat"], output)
    with pytest.raises(TypeError, match="output_dir"):
        archive.consolidate_directories([source], None)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="output_dir"):
        archive.consolidate_directories([source], "")
    existing_file = tmp_path / "not-a-directory"
    existing_file.write_text("x", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        archive.consolidate_directories([source], existing_file)

    with pytest.raises(ValueError, match="mode"):
        archive.consolidate_directories([source], output, mode="hardlink")
    with pytest.raises(ValueError, match="on_conflict"):
        archive.consolidate_directories([source], output, on_conflict="replace")
    for workers in (0, -1, True, "2"):
        with pytest.raises(ValueError, match="max_workers"):
            archive.consolidate_directories([source], output, max_workers=workers)
    for samples in (-1, True, 1.5):
        with pytest.raises(ValueError, match="max_error_samples"):
            archive.consolidate_directories([source], output, max_error_samples=samples)
    for pattern in ("", "/absolute/*.sac", "../outside/*"):
        with pytest.raises(ValueError, match="pattern"):
            archive.consolidate_directories([source], output, pattern=pattern)
    with pytest.raises(ValueError, match="pattern"):
        archive.consolidate_directories([source], output, pattern=None)


def test_unreadable_source_root_raises_permission_error(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.dat").write_text("data", encoding="utf-8")
    original_access = os.access

    def deny(path: object, mode: int, *args: object, **kwargs: object) -> bool:
        if Path(path) == source:
            return False
        return original_access(path, mode, *args, **kwargs)

    monkeypatch.setattr("seispy.archive.os.access", deny)
    output = tmp_path / "out"
    with pytest.raises(PermissionError, match="readable"):
        archive.consolidate_directories([source], output)
    assert not output.exists()


def test_overlapping_source_output_trees_are_rejected(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"sub/data.dat": "data"})
    for output in (source, source / "nested", tmp_path):
        with pytest.raises(ValueError, match="separate"):
            archive.consolidate_directories([source], output)
    assert not (source / "nested").exists()


def test_overlapping_source_output_trees_through_symlink_are_rejected(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"sub/data.dat": "data"})
    alias = tmp_path / "alias"
    _make_symlink(alias, source, directory=True)
    with pytest.raises(ValueError, match="separate"):
        archive.consolidate_directories([source], alias)
    with pytest.raises(ValueError, match="separate"):
        archive.consolidate_directories([source], alias / "child")


def test_copy_mode_copies_content_and_metadata_independently(tmp_path):
    source = tmp_path / "source"
    source_file = source / "group/data.bin"
    source_file.parent.mkdir(parents=True)
    source_file.write_bytes(b"payload")
    source_file.chmod(0o640)
    os.utime(source_file, (1_700_000_000, 1_700_000_000))
    empty = source / "empty.dat"
    empty.write_bytes(b"")
    before = _source_snapshot(source)
    output = tmp_path / "copy"

    summary = archive.consolidate_directories(
        [source], output, mode="copy", max_workers=4
    )

    destination = output / "group/data.bin"
    assert summary.mode == "copy"
    assert summary.files_copied == summary.succeeded == 2
    assert summary.symlinks_created == 0
    assert not destination.is_symlink()
    assert destination.read_bytes() == b"payload"
    assert destination.stat().st_mtime_ns == source_file.stat().st_mtime_ns
    assert stat.S_IMODE(destination.stat().st_mode) == 0o640
    assert (output / "empty.dat").is_file()
    assert (output / "empty.dat").read_bytes() == b""
    destination.write_bytes(b"changed")
    assert source_file.read_bytes() == b"payload"
    assert before == _source_snapshot(source)


def test_file_symlinks_use_canonical_target_and_directory_symlinks_are_ignored(
    tmp_path,
):
    source = tmp_path / "source"
    nested = source / "nested"
    nested.mkdir(parents=True)
    real_file = tmp_path / "real.dat"
    real_file.write_text("real", encoding="utf-8")
    _make_symlink(nested / "linked.dat", real_file)
    (source / "plain.dat").write_text("plain", encoding="utf-8")
    external = tmp_path / "external"
    external.mkdir()
    (external / "hidden.dat").write_text("ignore", encoding="utf-8")
    _make_symlink(source / "external_link", external, directory=True)
    _make_symlink(source / "self_link", source, directory=True)
    output = tmp_path / "out"

    summary = archive.consolidate_directories([source], output)
    assert summary.scanned_files == summary.matched_files == 2
    assert summary.succeeded == 2
    assert _data_files(output) == {"nested/linked.dat", "plain.dat"}
    assert os.readlink(output / "nested/linked.dat") == str(real_file.resolve())
    assert not (output / "external_link").exists()
    assert not (output / "self_link").exists()

    output2 = tmp_path / "copy"
    summary2 = archive.consolidate_directories([source], output2, mode="copy")
    assert summary2.files_copied == summary2.succeeded == 2
    assert (output2 / "nested/linked.dat").read_text() == "real"
    assert not (output2 / "nested/linked.dat").is_symlink()
    assert not (output2 / "external_link").exists()


def test_broken_source_symlink_is_a_recorded_failure(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "good.dat").write_text("good", encoding="utf-8")
    bad = source / "bad.dat"
    _make_symlink(bad, tmp_path / "missing.dat")
    output = tmp_path / "out"

    summary = archive.consolidate_directories([source], output, max_error_samples=2)

    assert summary.scanned_files == summary.matched_files == 2
    assert summary.succeeded == 1
    assert summary.failed == 1
    assert summary.skipped == 0
    assert summary.error_counts == {"broken_source_symlink": 1}
    assert not summary.ok
    assert summary.has_issues
    assert len(summary.issue_samples) == 1
    issue = summary.issue_samples[0]
    assert issue.source == source.resolve() / "bad.dat"
    assert issue.destination == output.resolve() / "bad.dat"
    assert issue.reason_code == "broken_source_symlink"
    assert "FileNotFoundError" in issue.error
    assert (output / "good.dat").exists()
    assert not (output / "bad.dat").exists()
    assert not (output / "bad.dat").is_symlink()
    assert "broken_source_symlink" in summary.log_path.read_text()


def test_special_files_are_ignored(tmp_path):
    if not hasattr(os, "mkfifo"):
        pytest.skip("FIFO creation is unavailable")
    source = tmp_path / "source"
    source.mkdir()
    (source / "ordinary.dat").write_text("value", encoding="utf-8")
    try:
        os.mkfifo(source / "pipe")
    except OSError as exc:
        pytest.skip(f"FIFO creation is unavailable: {exc}")
    output = tmp_path / "out"

    summary = archive.consolidate_directories([source], output)

    assert summary.scanned_files == summary.matched_files == 1
    assert summary.succeeded == 1
    assert summary.failed == 0
    assert _data_files(output) == {"ordinary.dat"}
    assert not (output / "pipe").exists()


def test_symlink_rerun_is_unchanged_and_accepts_equivalent_relative_link(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    source_file = source / "file.dat"
    source_file.write_text("value", encoding="utf-8")
    output = tmp_path / "out"
    first = archive.consolidate_directories([source], output)
    assert first.symlinks_created == 1
    destination = output / "file.dat"
    before = os.lstat(destination)

    second = archive.consolidate_directories([source], output)
    after = os.lstat(destination)
    assert second.succeeded == 1
    assert second.unchanged == 1
    assert second.symlinks_created == 0
    assert second.skipped == second.failed == second.conflicts == 0
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns

    destination.unlink()
    relative = os.path.relpath(source_file.resolve(), destination.parent)
    _make_symlink(destination, Path(relative))
    third = archive.consolidate_directories([source], output)
    assert third.unchanged == 1
    assert third.symlinks_created == 0
    assert third.conflicts == 0
    assert destination.resolve() == source_file.resolve()


@pytest.mark.parametrize("policy", ["skip", "overwrite"])
def test_idempotent_status_update_under_skip_and_overwrite(tmp_path, policy):
    source = tmp_path / "source"
    _write_tree(source, {"file.dat": "value"})
    output = tmp_path / "out"
    archive.consolidate_directories([source], output)
    destination = output / "file.dat"
    before = os.lstat(destination)

    summary = archive.consolidate_directories([source], output, on_conflict=policy)

    assert summary.succeeded == 1
    assert summary.unchanged == 1
    assert summary.skipped == summary.conflicts == 0
    assert summary.symlinks_created == 0
    assert os.lstat(destination).st_ino == before.st_ino
    assert os.lstat(destination).st_mtime_ns == before.st_mtime_ns


def test_skip_and_overwrite_account_for_matching_existing_candidate(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    _write_tree(source_a, {"same.dat": "first"})
    _write_tree(source_b, {"same.dat": "second"})
    output = tmp_path / "out"
    archive.consolidate_directories([source_b], output)

    skipped = archive.consolidate_directories(
        [source_a, source_b], output, on_conflict="skip"
    )
    assert skipped.succeeded == 1
    assert skipped.unchanged == 1
    assert skipped.skipped == 1
    assert skipped.conflicts == 1
    assert (output / "same.dat").resolve() == (source_b / "same.dat").resolve()

    overwritten = archive.consolidate_directories(
        [source_a, source_b], output, on_conflict="overwrite"
    )
    assert overwritten.succeeded == 1
    assert overwritten.unchanged == 1
    assert overwritten.skipped == 1
    assert overwritten.conflicts == 1
    assert overwritten.symlinks_created == 0
    assert (output / "same.dat").resolve() == (source_b / "same.dat").resolve()


def test_copy_rerun_is_unchanged_and_same_size_difference_is_a_conflict(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    source_file = source / "file.dat"
    source_file.write_text("AAAA", encoding="utf-8")
    output = tmp_path / "out"
    first = archive.consolidate_directories([source], output, mode="copy")
    assert first.files_copied == 1
    destination = output / "file.dat"
    before = destination.stat()

    second = archive.consolidate_directories([source], output, mode="copy")
    after = destination.stat()
    assert second.succeeded == 1
    assert second.unchanged == 1
    assert second.files_copied == 0
    assert second.conflicts == 0
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns

    destination.write_text("BBBB", encoding="utf-8")
    with pytest.raises(ValueError, match="conflict"):
        archive.consolidate_directories([source], output, mode="copy")
    assert destination.read_text(encoding="utf-8") == "BBBB"
    skipped = archive.consolidate_directories(
        [source], output, mode="copy", on_conflict="skip"
    )
    assert skipped.skipped == 1
    assert skipped.conflicts == 1
    assert skipped.succeeded == 0
    assert destination.read_text(encoding="utf-8") == "BBBB"
    overwritten = archive.consolidate_directories(
        [source], output, mode="copy", on_conflict="overwrite"
    )
    assert overwritten.succeeded == 1
    assert overwritten.files_copied == 1
    assert overwritten.conflicts == 1
    assert destination.read_text(encoding="utf-8") == "AAAA"
    assert source_file.read_text(encoding="utf-8") == "AAAA"


def test_error_policy_aborts_before_any_write(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    _write_tree(source_a, {"same.dat": "first", "a-only.dat": "a"})
    _write_tree(source_b, {"same.dat": "second", "b-only.dat": "b"})
    output = tmp_path / "out"
    with pytest.raises(ValueError, match="conflict"):
        archive.consolidate_directories([source_a, source_b], output)
    assert not output.exists()

    output2 = tmp_path / "existing"
    output2.mkdir()
    (output2 / "same.dat").write_text("old", encoding="utf-8")
    with pytest.raises(ValueError, match="conflict"):
        archive.consolidate_directories([source_a], output2)
    assert (output2 / "same.dat").read_text(encoding="utf-8") == "old"
    assert not (output2 / "a-only.dat").exists()
    assert not (output2 / "logs").exists()


def test_skip_and_overwrite_follow_source_order(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    _write_tree(source_a, {"same.dat": "first"})
    _write_tree(source_b, {"same.dat": "second"})

    skip_output = tmp_path / "skip"
    skipped = archive.consolidate_directories(
        [source_a, source_b], skip_output, on_conflict="skip"
    )
    assert skipped.total == 2
    assert skipped.succeeded == 1
    assert skipped.skipped == 1
    assert skipped.conflicts == 1
    assert (skip_output / "same.dat").resolve() == (source_a / "same.dat").resolve()
    assert (skip_output / "same.dat").read_text() == "first"

    overwrite_output = tmp_path / "overwrite"
    overwritten = archive.consolidate_directories(
        [source_a, source_b], overwrite_output, on_conflict="overwrite"
    )
    assert overwritten.total == 2
    assert overwritten.succeeded == 1
    assert overwritten.skipped == 1
    assert overwritten.conflicts == 1
    assert (overwrite_output / "same.dat").resolve() == (
        source_b / "same.dat"
    ).resolve()
    assert (overwrite_output / "same.dat").read_text() == "second"


def test_skip_and_overwrite_policies_for_existing_destination(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.dat").write_text("new", encoding="utf-8")
    output = tmp_path / "out"
    output.mkdir()
    existing = output / "file.dat"
    existing.write_text("old", encoding="utf-8")
    before = existing.stat()

    skipped = archive.consolidate_directories([source], output, on_conflict="skip")
    after = existing.stat()
    assert skipped.succeeded == 0
    assert skipped.skipped == 1
    assert skipped.conflicts == 1
    assert existing.read_text() == "old"
    assert after.st_ino == before.st_ino
    assert after.st_mtime_ns == before.st_mtime_ns

    overwritten = archive.consolidate_directories(
        [source], output, on_conflict="overwrite"
    )
    assert overwritten.succeeded == 1
    assert overwritten.conflicts == 1
    assert existing.is_symlink()
    assert existing.resolve() == (source / "file.dat").resolve()
    assert existing.read_text() == "new"


def test_overwrite_replaces_symlink_without_touching_its_target(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.dat").write_text("new", encoding="utf-8")
    victim = tmp_path / "victim.dat"
    victim.write_text("victim", encoding="utf-8")
    output = tmp_path / "out"
    output.mkdir()
    destination = output / "file.dat"
    _make_symlink(destination, victim)

    summary = archive.consolidate_directories([source], output, on_conflict="overwrite")

    assert summary.symlinks_created == 1
    assert summary.conflicts == 1
    assert destination.is_symlink()
    assert destination.resolve() == (source / "file.dat").resolve()
    assert victim.read_text(encoding="utf-8") == "victim"


def test_copy_mode_does_not_treat_an_existing_symlink_as_a_duplicate(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    source_file = source / "file.dat"
    source_file.write_text("same", encoding="utf-8")
    victim = tmp_path / "victim.dat"
    victim.write_text("same", encoding="utf-8")
    output = tmp_path / "out"
    output.mkdir()
    destination = output / "file.dat"
    _make_symlink(destination, victim)

    with pytest.raises(ValueError, match="conflict"):
        archive.consolidate_directories([source], output, mode="copy")
    skipped = archive.consolidate_directories(
        [source], output, mode="copy", on_conflict="skip"
    )
    assert skipped.skipped == 1
    assert destination.is_symlink()
    assert victim.read_text() == "same"

    overwritten = archive.consolidate_directories(
        [source], output, mode="copy", on_conflict="overwrite"
    )
    assert overwritten.files_copied == 1
    assert overwritten.conflicts == 1
    assert not destination.is_symlink()
    assert destination.read_text() == "same"
    assert victim.read_text() == "same"

    output2 = tmp_path / "out_source_link"
    output2.mkdir()
    destination2 = output2 / "file.dat"
    _make_symlink(destination2, source_file)
    second = archive.consolidate_directories(
        [source], output2, mode="copy", on_conflict="overwrite"
    )
    assert second.files_copied == 1
    assert not destination2.is_symlink()
    assert destination2.read_text() == "same"
    assert source_file.read_text() == "same"


@pytest.mark.parametrize("policy", ["error", "skip", "overwrite"])
def test_candidate_file_directory_structural_conflict_always_raises(tmp_path, policy):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    source_a.mkdir()
    (source_a / "group1").write_text("file", encoding="utf-8")
    _write_tree(source_b, {"group1/data.dat": "data"})
    output = tmp_path / "out"

    with pytest.raises(ValueError, match="structural conflict"):
        archive.consolidate_directories(
            [source_a, source_b], output, on_conflict=policy
        )
    assert not output.exists()
    assert (source_a / "group1").read_text() == "file"
    assert (source_b / "group1/data.dat").read_text() == "data"


def test_existing_output_directory_is_a_structural_conflict(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "group1").write_text("file", encoding="utf-8")
    output = tmp_path / "out"
    (output / "group1").mkdir(parents=True)
    sentinel = output / "group1/keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    with pytest.raises(ValueError, match="structural conflict"):
        archive.consolidate_directories([source], output, on_conflict="overwrite")
    assert (output / "group1").is_dir()
    assert sentinel.read_text() == "keep"
    assert not (output / "group1").is_symlink()


def test_existing_output_file_as_directory_ancestor_is_structural(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"group1/data.dat": "data"})
    output = tmp_path / "out"
    output.mkdir()
    blocker = output / "group1"
    blocker.write_text("blocker", encoding="utf-8")

    with pytest.raises(ValueError, match="structural conflict"):
        archive.consolidate_directories([source], output)
    assert blocker.read_text() == "blocker"
    assert not (output / "group1/data.dat").exists()


def test_incremental_additions_preserve_existing_output(tmp_path):
    source1 = tmp_path / "source1"
    _write_tree(source1, {"a.dat": "A"})
    output = tmp_path / "out"
    first = archive.consolidate_directories([source1], output)
    assert first.succeeded == 1
    old_link = output / "a.dat"
    old_stat = os.lstat(old_link)

    keep = output / "keep.txt"
    keep.write_text("keep", encoding="utf-8")
    source2 = tmp_path / "source2"
    _write_tree(source2, {"sub/b.dat": "B"})
    second = archive.consolidate_directories([source2], output)
    assert second.matched_files == 1
    assert second.succeeded == 1
    assert second.failed == second.skipped == second.conflicts == 0
    assert os.lstat(old_link).st_ino == old_stat.st_ino
    assert (output / "a.dat").read_text() == "A"
    assert (output / "sub/b.dat").is_symlink()
    assert keep.read_text() == "keep"

    source3 = tmp_path / "source3"
    _write_tree(source3, {"a.dat": "NEW"})
    third = archive.consolidate_directories([source3], output, on_conflict="skip")
    assert third.succeeded == 0
    assert third.skipped == 1
    assert third.conflicts == 1
    assert (output / "a.dat").resolve() == old_link.resolve()
    assert (output / "a.dat").read_text() == "A"

    fourth = archive.consolidate_directories([source3], output, on_conflict="overwrite")
    assert fourth.succeeded == 1
    assert fourth.conflicts == 1
    assert (output / "a.dat").read_text() == "NEW"
    assert keep.read_text() == "keep"
    assert (output / "sub/b.dat").exists()


def test_symlink_output_ancestor_escape_is_rejected(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"group1/x.dat": "x"})
    output = tmp_path / "out"
    output.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _make_symlink(output / "group1", outside, directory=True)

    with pytest.raises(ValueError, match="symlink"):
        archive.consolidate_directories([source], output)
    assert list(outside.rglob("*")) == []

    output2 = tmp_path / "out2"
    (output2 / "logs").mkdir(parents=True)
    _make_symlink(output2 / "logs/reports", outside, directory=True)
    with pytest.raises(ValueError, match="symlink"):
        archive.consolidate_directories([source], output2)
    assert list(outside.rglob("*")) == []


def test_symlink_run_artifact_ancestor_is_rejected(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"x.dat": "x"})
    output = tmp_path / "out"
    output.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _make_symlink(output / "logs", outside, directory=True)

    with pytest.raises(ValueError, match="symlink"):
        archive.consolidate_directories([source], output)
    assert list(outside.rglob("*")) == []


def test_matched_files_cannot_collide_with_reserved_run_artifacts(
    tmp_path, monkeypatch
):
    source = tmp_path / "source"
    _write_tree(source, {"logs": "data"})
    output = tmp_path / "out"
    with pytest.raises(ValueError, match="artifact"):
        archive.consolidate_directories([source], output)
    assert not output.exists()

    monkeypatch.setattr("seispy.archive.new_run_id", lambda: "fixed")
    source2 = tmp_path / "source2"
    _write_tree(
        source2,
        {"logs/reports/consolidate-directories-fixed.json": "data"},
    )
    with pytest.raises(ValueError, match="artifact"):
        archive.consolidate_directories([source2], tmp_path / "out2")
    assert not (tmp_path / "out2").exists()


def test_destination_symlink_to_directory_is_structural_conflict(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "x.dat").write_text("x", encoding="utf-8")
    output = tmp_path / "out"
    output.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    destination = output / "x.dat"
    _make_symlink(destination, outside, directory=True)

    with pytest.raises(ValueError, match="structural conflict"):
        archive.consolidate_directories([source], output, on_conflict="overwrite")
    assert destination.is_symlink()
    assert list(outside.rglob("*")) == []


@pytest.mark.parametrize("mode", ["symlink", "copy"])
def test_source_bytes_and_metadata_are_never_modified(tmp_path, mode):
    source = tmp_path / "source"
    _write_tree(source, {"a.dat": "A", "sub/b.dat": "B"})
    source_file = source / "sub/b.dat"
    source_file.chmod(0o600)
    os.utime(source_file, (1_700_000_000, 1_700_000_000))
    before = _source_snapshot(source)
    output = tmp_path / f"out_{mode}"

    archive.consolidate_directories(
        [source], output, mode=mode, on_conflict="overwrite"
    )
    assert before == _source_snapshot(source)


@pytest.mark.parametrize("policy", ["skip", "overwrite"])
def test_serial_and_parallel_results_match_with_conflicts(tmp_path, policy):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    _write_tree(
        source_a,
        {"same.dat": "first", "a.dot": "A", "nested/shared.dat": "S"},
    )
    _write_tree(source_b, {"same.dat": "second", "b.dot": "B"})
    serial_output = tmp_path / "serial"
    parallel_output = tmp_path / "parallel"

    serial = archive.consolidate_directories(
        [source_a, source_b],
        serial_output,
        on_conflict=policy,
        max_workers=1,
    )
    parallel = archive.consolidate_directories(
        [source_a, source_b],
        parallel_output,
        on_conflict=policy,
        max_workers=4,
    )

    assert _data_entries(serial_output) == _data_entries(parallel_output)
    for name in _data_files(serial_output):
        assert (serial_output / name).read_text() == (
            parallel_output / name
        ).read_text()
    fields = (
        "source_dir_count",
        "scanned_files",
        "matched_files",
        "unique_destinations",
        "total",
        "succeeded",
        "skipped",
        "failed",
        "symlinks_created",
        "files_copied",
        "unchanged",
        "conflicts",
        "mode",
        "pattern",
        "on_conflict",
        "error_counts",
    )
    assert [getattr(serial, name) for name in fields] == [
        getattr(parallel, name) for name in fields
    ]
    expected = source_a if policy == "skip" else source_b
    assert (serial_output / "same.dat").resolve() == (expected / "same.dat").resolve()
    assert (parallel_output / "same.dat").resolve() == (expected / "same.dat").resolve()


@pytest.mark.parametrize("mode", ["symlink", "copy"])
def test_parallel_creation_of_shared_parent_directories(tmp_path, mode):
    source = tmp_path / "source"
    files = {f"shared/deep/file_{index:02d}.dat": str(index) for index in range(40)}
    _write_tree(source, files)
    output = tmp_path / "out"

    summary = archive.consolidate_directories(
        [source], output, mode=mode, max_workers=8
    )

    assert summary.total == summary.succeeded == 40
    assert summary.failed == 0
    assert _data_files(output) == set(files)
    assert (output / "shared/deep").is_dir()
    assert not (output / "shared/deep").is_symlink()


def test_symlink_failure_never_falls_back_to_copy(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file.dat").write_text("data", encoding="utf-8")

    def fail(*args, **kwargs):
        raise PermissionError("symlink creation is not permitted")

    monkeypatch.setattr("seispy.archive.os.symlink", fail)
    output = tmp_path / "out"
    summary = archive.consolidate_directories([source], output)

    assert summary.total == 1
    assert summary.failed == 1
    assert summary.succeeded == 0
    assert summary.symlinks_created == 0
    assert summary.files_copied == 0
    assert summary.error_counts == {"symlink_failed": 1}
    assert summary.issue_samples[0].reason_code == "symlink_failed"
    assert "PermissionError" in summary.issue_samples[0].error
    assert not (output / "file.dat").exists()
    assert not (output / "file.dat").is_symlink()


def test_parallel_failure_is_isolated_and_reported(tmp_path, monkeypatch):
    source = tmp_path / "source"
    files = {f"file_{index}.dat": str(index) for index in range(8)}
    _write_tree(source, files)
    original_copy2 = shutil.copy2

    def flaky_copy2(source_path, destination, *args, **kwargs):
        if Path(source_path).name == "file_3.dat":
            Path(destination).write_bytes(b"partial")
            raise OSError("disk full")
        return original_copy2(source_path, destination, *args, **kwargs)

    monkeypatch.setattr("seispy._file_operations.shutil.copy2", flaky_copy2)
    output = tmp_path / "out"

    summary = archive.consolidate_directories(
        [source], output, mode="copy", max_workers=4
    )

    assert summary.total == 8
    assert summary.succeeded == 7
    assert summary.failed == 1
    assert summary.files_copied == 7
    assert summary.error_counts == {"copy_failed": 1}
    assert len(summary.issue_samples) == 1
    assert summary.issue_samples[0].source.name == "file_3.dat"
    assert "OSError" in summary.issue_samples[0].error
    expected = {name for name in files if name != "file_3.dat"}
    assert _data_files(output) == expected
    assert not (output / "file_3.dat").exists()


def test_error_samples_are_bounded_and_parallel_order_is_deterministic(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "good.dat").write_text("good", encoding="utf-8")
    for name in ("a.dat", "b.dat", "c.dat", "d.dat", "e.dat"):
        _make_symlink(source / name, source / f"missing-{name}")

    serial_output = tmp_path / "serial"
    serial = archive.consolidate_directories(
        [source],
        serial_output,
        max_workers=1,
        max_error_samples=2,
    )
    parallel_output = tmp_path / "parallel"
    parallel = archive.consolidate_directories(
        [source],
        parallel_output,
        max_workers=4,
        max_error_samples=2,
    )

    for summary in (serial, parallel):
        assert summary.total == 6
        assert summary.succeeded == 1
        assert summary.failed == 5
        assert summary.error_counts == {"broken_source_symlink": 5}
        assert [issue.source.name for issue in summary.issue_samples] == [
            "a.dat",
            "b.dat",
        ]
    assert [issue.source.name for issue in serial.issue_samples] == [
        issue.source.name for issue in parallel.issue_samples
    ]

    zero_output = tmp_path / "zero"
    zero = archive.consolidate_directories([source], zero_output, max_error_samples=0)
    assert zero.issue_samples == ()
    assert zero.error_counts == {"broken_source_symlink": 5}
    assert zero.failed == 5


def test_report_log_and_summary_are_consistent(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"a.dat": "A", "nested/b.dat": "B"})
    output = tmp_path / "out"

    summary = archive.consolidate_directories(
        [source], output, mode="copy", max_workers=1
    )

    assert summary.src_path == source.resolve()
    assert summary.output_path == summary.output_dir == output.resolve()
    data = json.loads(summary.report_path.read_text(encoding="utf-8"))
    log_text = summary.log_path.read_text(encoding="utf-8")
    assert data["run_id"] == summary.run_id
    assert data["status"] == "completed"
    assert data["total"] == summary.total == 2
    assert data["succeeded"] == summary.succeeded == 2
    assert data["failed"] == summary.failed == 0
    assert data["skipped"] == summary.skipped == 0
    assert data["matched_files"] == summary.matched_files == 2
    assert data["scanned_files"] == summary.scanned_files == 2
    assert data["unique_destinations"] == summary.unique_destinations == 2
    assert data["files_copied"] == summary.files_copied == 2
    assert data["symlinks_created"] == summary.symlinks_created == 0
    assert data["unchanged"] == summary.unchanged == 0
    assert data["conflicts"] == summary.conflicts == 0
    assert data["source_dir_count"] == summary.source_dir_count == 1
    assert data["source_dirs"] == [str(source.resolve())]
    assert data["src_path"] == str(source.resolve())
    assert data["output_dir"] == str(output.resolve())
    assert data["output_path"] == str(output.resolve())
    assert data["mode"] == "copy"
    assert data["pattern"] == "*"
    assert data["on_conflict"] == "error"
    assert data["error_counts"] == {}
    assert data["issue_samples"] == []
    assert data["report_path"] == str(summary.report_path)
    assert data["log_path"] == str(summary.log_path)
    assert data["duration_seconds"] >= 0
    assert "run_id=" in log_text
    assert "planned total=2" in log_text


def test_report_and_log_can_be_disabled(tmp_path):
    source = tmp_path / "source"
    _write_tree(source, {"a.dat": "A"})
    output = tmp_path / "out"

    summary = archive.consolidate_directories(
        [source], output, save_report=False, save_log=False
    )

    assert summary.report_path is None
    assert summary.log_path is None
    assert not (output / "logs").exists()
    assert (output / "a.dat").is_symlink()

    output2 = tmp_path / "out_none"
    issue_only = archive.consolidate_directories([source], output2, save_report=None)
    assert issue_only.report_path is None
    assert issue_only.log_path is not None
    assert issue_only.log_path.is_file()
    assert not list(output2.rglob("*.json"))


def test_max_workers_one_does_not_create_a_thread_pool(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _write_tree(source, {"a.dat": "A", "b.dat": "B"})

    def forbidden(*args, **kwargs):
        raise AssertionError("ThreadPoolExecutor should not be used")

    monkeypatch.setattr("seispy._file_operations.ThreadPoolExecutor", forbidden)
    summary = archive.consolidate_directories([source], tmp_path / "out", max_workers=1)
    assert summary.succeeded == 2
