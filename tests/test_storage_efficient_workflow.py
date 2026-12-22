"""End-to-end low-storage event-waveform workflows vs copy baselines."""

from __future__ import annotations

import os
from pathlib import Path
import shutil

import numpy as np
import obspy
from obspy import UTCDateTime
import pytest

from seispy import archive, event, waveform
from seispy.waveform import TraceFilter


EVENT_TIMES = {
    "20240101000000": UTCDateTime("2024-01-01T00:00:00"),
    "20240102000000": UTCDateTime("2024-01-02T00:00:00"),
}

SELECTED_FILES = {
    "20240101000000/NZ.AAA.10.HHZ.20240101000000.sac",
    "20240101000000/NZ.AAA.10.HHN.20240101000000.sac",
    "20240102000000/NZ.AAA.10.HHZ.20240102000000.sac",
    "20240101000000/XX.BBB.00.HHZ.20240101000000.sac",
}

ALL_FILES = SELECTED_FILES | {
    "20240101000000/YY.CCC.00.BHZ.20240101000000.sac",
    "20240102000000/YY.CCC.00.BHZ.20240102000000.sac",
}


def _write_sac(
    path: Path,
    *,
    event_dir: str,
    network: str,
    station: str,
    location: str,
    channel: str,
    rate: float,
    gcarc: float,
    evdp: float,
    phase: float = 0.0,
) -> Path:
    npts = int(30 * rate)
    positions = np.arange(npts, dtype=np.float32)
    data = (
        np.sin(positions * 0.021 + phase) + 0.25 * np.cos(positions * 0.003 + phase)
    ).astype(np.float32)
    trace = obspy.Trace(data)
    trace.stats.network = network
    trace.stats.station = station
    trace.stats.location = location
    trace.stats.channel = channel
    trace.stats.sampling_rate = rate
    trace.stats.starttime = EVENT_TIMES[event_dir]
    trace.stats.sac = {
        "b": 0.0,
        "o": 0.0,
        "evdp": evdp,
        "gcarc": gcarc,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    trace.write(str(path), format="SAC")
    return path


def _link(link: Path, target: Path, *, directory: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"symbolic links are unavailable: {exc}")


def _write_dataset(root: Path) -> dict[str, Path | None]:
    net1 = root / "net1" / "events_deconvolved"
    net2 = root / "net2" / "events_deconvolved"
    mapping: dict[str, Path | None] = {}

    def put(relative: str, **kwargs) -> Path:
        event_dir = relative.split("/")[0]
        path = net1 / relative
        mapping[relative] = path
        return _write_sac(path, event_dir=event_dir, **kwargs)

    put(
        "20240101000000/NZ.AAA.10.HHZ.20240101000000.sac",
        network="NZ",
        station="AAA",
        location="10",
        channel="HHZ",
        rate=20,
        gcarc=30,
        evdp=10,
        phase=0.1,
    )
    put(
        "20240101000000/NZ.AAA.10.HHN.20240101000000.sac",
        network="NZ",
        station="AAA",
        location="10",
        channel="HHN",
        rate=20,
        gcarc=30,
        evdp=10,
        phase=0.2,
    )
    put(
        "20240102000000/NZ.AAA.10.HHZ.20240102000000.sac",
        network="NZ",
        station="AAA",
        location="10",
        channel="HHZ",
        rate=20,
        gcarc=40,
        evdp=20,
        phase=0.3,
    )
    put(
        "20240101000000/YY.CCC.00.BHZ.20240101000000.sac",
        network="YY",
        station="CCC",
        location="00",
        channel="BHZ",
        rate=20,
        gcarc=120,
        evdp=10,
        phase=0.4,
    )

    external = root / "raw_storage" / "original_bbb_event1.dat"
    _write_sac(
        external,
        event_dir="20240101000000",
        network="XX",
        station="BBB",
        location="00",
        channel="HHZ",
        rate=40,
        gcarc=50,
        evdp=20,
        phase=0.5,
    )
    middle = root / "raw_storage" / "middle_bbb_event1.dat"
    _link(middle, external)
    visible = net2 / "20240101000000/XX.BBB.00.HHZ.20240101000000.sac"
    visible.parent.mkdir(parents=True, exist_ok=True)
    _link(visible, Path(os.path.relpath(middle, visible.parent)))
    mapping[visible.relative_to(net2).as_posix()] = external

    depth_rejected = net2 / "20240102000000/YY.CCC.00.BHZ.20240102000000.sac"
    _write_sac(
        depth_rejected,
        event_dir="20240102000000",
        network="YY",
        station="CCC",
        location="00",
        channel="BHZ",
        rate=20,
        gcarc=30,
        evdp=100,
        phase=0.6,
    )
    mapping[depth_rejected.relative_to(net2).as_posix()] = depth_rejected
    return {"net1": net1, "net2": net2, "targets": mapping}


def _relative_sac_files(root: Path) -> set[str]:
    return {
        path.relative_to(root).as_posix()
        for path in root.rglob("*.sac")
        if path.is_file() or path.is_symlink()
    }


def _snapshot(root: Path, targets: dict[str, Path | None]) -> dict[str, tuple]:
    snapshot: dict[str, tuple] = {}
    for relative in sorted(ALL_FILES):
        path = root / "net1" / "events_deconvolved" / relative
        if not path.exists():
            path = root / "net2" / "events_deconvolved" / relative
        if not path.exists():
            path = root / relative
        source = targets[relative] or path
        snapshot[relative] = (source.read_bytes(), source.stat().st_mtime_ns)
    return snapshot


def _run_workflow(base: Path, sources: dict, *, mode: str, stages: tuple[str, ...]):
    events = base / "events"
    selected = base / "events_selected"
    consolidation = archive.consolidate_directories(
        [sources["net1"], sources["net2"]],
        events,
        pattern="*.sac",
        mode=mode,
        save_report=False,
        save_log=False,
    )
    selection = event.select_event_waveforms(
        events,
        selected,
        pattern="*.sac",
        distance_deg=(0, 60),
        depth_km=(0, 70),
        trace_filter=TraceFilter(min_duration_seconds=10),
        mode=mode,
        max_workers=2,
        save_report=False,
        save_log=False,
    )
    assert _relative_sac_files(events) == ALL_FILES
    assert _relative_sac_files(selected) == SELECTED_FILES
    if mode == "symlink":
        for path in list(selected.rglob("*.sac")):
            assert path.is_symlink()
            assert path.exists()
        for relative in ALL_FILES:
            target = sources["targets"][relative]
            assert target is not None
            assert os.readlink(events / relative) == str(target.resolve())
        for relative in SELECTED_FILES:
            target = sources["targets"][relative]
            assert target is not None
            assert os.readlink(selected / relative) == str(target.resolve())
    # Remove the intermediate consolidated links before downstream processing.
    shutil.rmtree(events)
    for path in list(selected.rglob("*.sac")):
        assert path.exists()
        _ = path.read_bytes()

    current = selected
    stage_summaries: list[object] = []
    for index, stage in enumerate(stages):
        target = base / f"{index + 1}_{stage}"
        if stage == "decimate":
            summary = waveform.decimate_waveforms(
                current,
                factors=4,
                backend="scipy",
                pattern="*.sac",
                output_dir=target,
                max_workers=1,
                files_per_pool=1024,
                batch_size=100,
                save_report=False,
                save_log=False,
            )
        elif stage == "trim":
            summary = event.trim_event_waveforms(
                current,
                target,
                time_window=(0, 20),
                reference="origin",
                pattern="*.sac",
                overwrite=False,
                max_workers=1,
                errors_csv=None,
            )
        else:  # pragma: no cover
            raise AssertionError(stage)
        stage_summaries.append(summary)
        current = target
    return {
        "consolidation": consolidation,
        "selection": selection,
        "selected": selected,
        "stage_summaries": stage_summaries,
        "stages": stages,
        "final": current,
    }


@pytest.mark.parametrize(
    "stages",
    [
        pytest.param(("decimate",), id="A-consolidate-select-decimate"),
        pytest.param(("trim",), id="B-consolidate-select-trim"),
        pytest.param(("decimate", "trim"), id="C-decimate-then-trim"),
        pytest.param(("trim", "decimate"), id="D-trim-then-decimate"),
    ],
)
def test_all_storage_efficient_workflows_match_copy_baselines(tmp_path, stages):
    dataset_root = tmp_path / "data"
    sources = _write_dataset(dataset_root)
    before = _snapshot(dataset_root, sources["targets"])

    copy_result = _run_workflow(
        tmp_path / "copy_workflow", sources, mode="copy", stages=stages
    )
    link_result = _run_workflow(
        tmp_path / "symlink_workflow", sources, mode="symlink", stages=stages
    )

    assert copy_result["selection"].selected_files == 4
    assert link_result["selection"].selected_files == 4
    assert copy_result["selection"].selected_events == 2
    assert link_result["selection"].selected_events == 2
    assert (
        copy_result["selection"].skipped_by_reason
        == link_result["selection"].skipped_by_reason
        == {
            "time": 0,
            "distance": 1,
            "depth": 1,
            "quality": 0,
            "conflict": 0,
        }
    )
    assert copy_result["consolidation"].files_copied == 6
    assert link_result["consolidation"].symlinks_created == 6
    assert link_result["consolidation"].files_copied == 0
    assert copy_result["selection"].files_copied == 4
    assert link_result["selection"].symlinks_created == 4

    # Every selected and derived path keeps the same logical event layout.
    for stage_index, (copy_stage, link_stage) in enumerate(
        zip(copy_result["stage_summaries"], link_result["stage_summaries"], strict=True)
    ):
        del stage_index
        assert copy_stage.succeeded == link_stage.succeeded == 4
        assert copy_stage.failed == link_stage.failed == 0
        assert copy_stage.total == link_stage.total == 4
    assert copy_result["stages"] == stages == link_result["stages"]

    # Compare the corresponding copy and symlink outputs of this scientific order.
    def _all_stage_dirs(result: dict) -> list[Path]:
        dirs = [result["selected"]]
        base = result["selected"].parent
        for index in range(1, len(stages) + 1):
            name = f"{index}_{stages[index - 1]}"
            dirs.append(base / name)
        return dirs

    copy_stage_dirs = _all_stage_dirs(copy_result)
    link_stage_dirs = _all_stage_dirs(link_result)
    for copy_dir, link_dir in zip(
        copy_stage_dirs[1:], link_stage_dirs[1:], strict=True
    ):
        assert _relative_sac_files(copy_dir) == _relative_sac_files(link_dir)
        for relative in _relative_sac_files(copy_dir):
            assert not (copy_dir / relative).is_symlink()
            assert not (link_dir / relative).is_symlink()
            left = obspy.read(str(copy_dir / relative))[0]
            right = obspy.read(str(link_dir / relative))[0]
            assert left.stats.sampling_rate == right.stats.sampling_rate
            assert left.stats.npts == right.stats.npts
            assert left.stats.starttime == right.stats.starttime
            np.testing.assert_allclose(left.data, right.data, rtol=1e-7, atol=1e-7)

    assert _relative_sac_files(link_result["final"]) == SELECTED_FILES
    assert _relative_sac_files(copy_result["final"]) == SELECTED_FILES
    assert len(link_result["stage_summaries"]) == len(stages)
    assert before == _snapshot(dataset_root, sources["targets"])

    finals = []
    for result in (copy_result, link_result):
        final = result["final"]
        finals.append(
            {
                p.relative_to(final).as_posix(): p.read_bytes()
                for p in final.rglob("*.sac")
            }
        )
        shutil.rmtree(result["selected"])
        for relative, expected in finals[-1].items():
            assert (final / relative).read_bytes() == expected

    # Actual computed outputs no longer depend on source or intermediate trees.
    shutil.rmtree(dataset_root)
    for result, saved in zip((copy_result, link_result), finals, strict=True):
        final = result["final"]
        for relative, expected in saved.items():
            assert (final / relative).read_bytes() == expected


def test_deleting_selected_symlink_and_consolidated_tree_keeps_source(tmp_path):
    sources = _write_dataset(tmp_path / "data")
    base = tmp_path / "workflow"
    events = base / "events"
    selected = base / "events_selected"
    archive.consolidate_directories(
        [sources["net1"], sources["net2"]],
        events,
        pattern="*.sac",
        mode="symlink",
        save_report=False,
        save_log=False,
    )
    event.select_event_waveforms(
        events,
        selected,
        distance_deg=(0, 60),
        depth_km=(0, 70),
        trace_filter=TraceFilter(min_duration_seconds=10),
        mode="symlink",
        max_workers=2,
        save_report=False,
        save_log=False,
    )
    source = sources["net2"] / "20240101000000/XX.BBB.00.HHZ.20240101000000.sac"
    actual = sources["targets"][source.relative_to(sources["net2"]).as_posix()]
    selected_file = selected / "20240101000000" / "XX.BBB.00.HHZ.20240101000000.sac"
    original = actual.read_bytes()
    selected_file.unlink()
    assert actual.read_bytes() == original
    assert source.exists()
    shutil.rmtree(events)
    assert actual.read_bytes() == original
    assert source.exists()
