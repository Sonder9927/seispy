"""Horizontal orientation preserves raw SAC data."""

from pathlib import Path
from unittest.mock import patch

import numpy as np
import obspy
import pytest
from obspy.core.inventory import Channel, Inventory, Network, Station

from seispy.waveform import _correction, correct_horizontal_orientation
from seispy.waveform import horizontal_orientation as rotation

START = obspy.UTCDateTime("2024-01-01")


def inventory(angles=(30, 120), dip=0, codes=("HH1", "HH2")):
    channels = [
        Channel(
            code,
            "10",
            0,
            0,
            0,
            0,
            azimuth=az,
            dip=dip,
            sample_rate=100,
            start_date=START - 86400,
            end_date=START + 86400,
        )
        for code, az in zip(codes, angles, strict=True)
    ]
    return Inventory(
        [Network("NZ", stations=[Station("STA", 0, 0, 0, channels=channels)])], "test"
    )


def put(root, code, data, start=START, segment=""):
    root.mkdir(parents=True, exist_ok=True)
    tr = obspy.Trace(
        np.asarray(data, dtype=np.float32),
        header=dict(
            network="NZ",
            station="STA",
            location="10",
            channel=code,
            starttime=start,
            sampling_rate=1,
        ),
    )
    tr.stats.sac = dict(evdp=35, gcarc=45, o=-10)
    path = root / f"NZ.STA.10.{code}.20240101000000{segment}.sac"
    tr.write(str(path), format="SAC")
    return path


def pair(tmp_path, angles=(30, 120), offset=0, codes=("HH1", "HH2")):
    north = np.sin(np.arange(100) / 8)
    east = np.cos(np.arange(100) / 9)
    paths = []
    for i, (code, az) in enumerate(zip(codes, angles, strict=True)):
        data = np.cos(np.deg2rad(az)) * north + np.sin(np.deg2rad(az)) * east
        paths.append(put(tmp_path / "event", code, data, START + (offset if i else 0)))
    return paths, north, east


def test_rotation_numbers_headers_untouched_vertical(tmp_path):
    paths, north, east = pair(tmp_path, offset=1e-6)
    vertical = put(tmp_path / "event", "HHZ", np.arange(150))
    original = vertical.read_bytes()
    originals = [path.read_bytes() for path in paths]
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.rotated_pairs == 1
    assert not result.has_issues
    assert [path.read_bytes() for path in paths] == originals
    assert vertical.read_bytes() == original
    for suffix, expected, az in zip("NE", (north, east), (0, 90), strict=True):
        path = next(tmp_path.rglob(f"*.HH{suffix}.*.sac"))
        tr = obspy.read(str(path))[0]
        np.testing.assert_allclose(tr.data, expected, atol=2e-7)
        assert tr.stats.channel == tr.stats.sac.kcmpnm == f"HH{suffix}"
        assert tr.stats.sac.cmpaz == az
        assert tr.stats.sac.cmpinc == 90
        assert tr.stats.sac.evdp == 35
        assert tr.stats.sac.kuser1 == "SPORI"
        assert tr.stats.starttime == START
    assert (
        correct_horizontal_orientation(
            tmp_path, inventory(), components=("HH1", "HH2")
        ).conflict_pairs
        == 1
    )


@pytest.mark.parametrize(
    "mode", ["existing", "singular", "tilt", "missing_metadata", "write_failure"]
)
def test_failure_retains_originals(tmp_path, mode):
    paths, _, _ = pair(tmp_path)
    originals = [p.read_bytes() for p in paths]
    inv = inventory()
    if mode == "existing":
        put(tmp_path / "event", "HHN", np.arange(100))
    elif mode == "singular":
        inv = inventory((30, 30))
    elif mode == "tilt":
        inv = inventory(dip=5)
    elif mode == "missing_metadata":
        inv = Inventory([], "empty")
    if mode == "write_failure":
        with patch(
            "seispy.waveform._correction.commit_output",
            side_effect=[None, OSError("disk")],
        ):
            result = correct_horizontal_orientation(
                tmp_path, inv, components=("HH1", "HH2")
            )
    else:
        result = correct_horizontal_orientation(
            tmp_path, inv, components=("HH1", "HH2")
        )
    assert result.failed_pairs == 1
    assert [p.read_bytes() for p in paths] == originals
    assert not list(tmp_path.rglob("*.HHE.*.sac"))


@pytest.mark.parametrize("offset", [0.01, 1])
def test_mismatched_grid_does_not_trim(tmp_path, offset):
    paths, _, _ = pair(tmp_path, offset=offset)
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.unpaired_files == 2
    assert all(p.exists() for p in paths)


@pytest.mark.parametrize(
    ("longer", "extra", "offset", "accepted"),
    [(0, 1, 0, True), (1, 1, 0, True), (1, 2, 0, False), (1, 1, 1, False)],
)
def test_trailing_samples(tmp_path, caplog, longer, extra, offset, accepted):
    paths, north, east = pair(tmp_path, offset=offset)
    trace = obspy.read(str(paths[longer]))[0]
    trace.data = np.append(trace.data, np.repeat(trace.data[-1], extra))
    trace.write(str(paths[longer]), format="SAC")
    originals = [path.read_bytes() for path in paths]

    with caplog.at_level("INFO", logger=rotation.__name__):
        summary = correct_horizontal_orientation(
            tmp_path, inventory(), components=("HH1", "HH2")
        )

    assert summary.rotated_pairs == int(accepted)
    assert summary.tail_adjusted_pairs == int(accepted)
    assert summary.unpaired_files == (0 if accepted else 2)
    assert [path.read_bytes() for path in paths] == originals
    if accepted:
        assert "Omitted one trailing sample" in caplog.text
        assert str(paths[longer]) in caplog.text
        for code, expected in zip(("HHN", "HHE"), (north, east), strict=True):
            output = next(tmp_path.rglob(f"*.{code}.*.sac"))
            np.testing.assert_allclose(
                obspy.read(str(output))[0].data, expected, atol=2e-7
            )
    else:
        assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


@pytest.mark.parametrize(
    ("rate", "boundary_ns"),
    [(1, 100_000), (5, 20_000), (25, 4_000), (100, 1_000), (200, 500)],
)
@pytest.mark.parametrize("sign", [-1, 1])
def test_start_tolerance_at_sample_rate_boundary(rate, boundary_ns, sign):
    first = obspy.Trace(np.zeros(4), header={"sampling_rate": rate, "starttime": START})
    second = obspy.Trace(np.zeros(5), header={"sampling_rate": rate})
    second.stats.starttime = obspy.UTCDateTime(ns=START.ns + sign * boundary_ns)
    assert rotation._compatible(first, second)
    assert rotation._compatible(second, first)

    second.stats.starttime = obspy.UTCDateTime(ns=START.ns + sign * (boundary_ns + 1))
    assert not rotation._compatible(first, second)


def test_start_tolerance_rejects_whole_sample_offset_at_high_rate():
    first = obspy.Trace(
        np.zeros(4), header={"sampling_rate": 1_000_000, "starttime": START}
    )
    second = first.copy()
    second.stats.starttime = obspy.UTCDateTime(ns=START.ns + 1_000)
    assert not rotation._compatible(first, second)


@pytest.mark.parametrize("offset_us", [-5, -4, 4, 5])
def test_preflight_and_rotation_share_start_and_tail_tolerance(tmp_path, offset_us):
    paths, north, east = pair(tmp_path, offset=offset_us * 1e-6)
    for i, path in enumerate(paths):
        trace = obspy.read(str(path))[0]
        trace.stats.sampling_rate = 25
        if i == 1:
            trace.data = np.append(trace.data, trace.data[-1])
        trace.write(str(path), format="SAC")

    preflight = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2"), preflight=True
    )
    actual = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )

    accepted = abs(offset_us) <= 4
    assert preflight.ready_pairs == actual.rotated_pairs == int(accepted)
    assert (
        preflight.preflight_tail_adjustment_pairs
        == actual.tail_adjusted_pairs
        == int(accepted)
    )
    assert preflight.unpaired_files == actual.unpaired_files == (0 if accepted else 2)

    if accepted:
        for code, expected in zip(("HHN", "HHE"), (north, east), strict=True):
            path = next(tmp_path.rglob(f"*.{code}.*.sac"))
            trace = obspy.read(str(path))[0]
            assert trace.stats.starttime == START
            np.testing.assert_allclose(trace.data, expected, atol=2e-7)
    else:
        assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


def test_preflight_only_reads_headers_and_writes_nothing(tmp_path):
    source = tmp_path / "source"
    paths, _, _ = pair(source)
    trace = obspy.read(str(paths[1]))[0]
    trace.data = np.append(trace.data, trace.data[-1])
    trace.write(str(paths[1]), format="SAC")
    originals = [path.read_bytes() for path in paths]
    output = tmp_path / "output"

    with patch.object(
        rotation, "read_one", side_effect=AssertionError("read samples")
    ) as read_waveform:
        summary = correct_horizontal_orientation(
            source,
            inventory(),
            components=("HH1", "HH2"),
            output_dir=output,
            preflight=True,
        )
    read_waveform.assert_not_called()

    assert summary.preflight
    assert summary.ready_pairs == summary.total_pairs == 1
    assert summary.preflight_tail_adjustment_pairs == 1
    assert summary.rotated_pairs == summary.tail_adjusted_pairs == 0
    assert not summary.has_issues
    assert not output.exists()
    assert [path.read_bytes() for path in paths] == originals

    with patch.object(rotation, "_publish_pair", side_effect=OSError("write failed")):
        failed = correct_horizontal_orientation(
            source, inventory(), components=("HH1", "HH2")
        )
    assert failed.failed_pairs == 1
    assert failed.tail_adjusted_pairs == 0


@pytest.mark.parametrize(
    ("metadata", "error"),
    [
        (lambda: Inventory([], "empty"), "full-coverage metadata epoch"),
        (lambda: inventory(dip=2), "Horizontal Dip exceeds"),
        (lambda: inventory((30, 30)), "singular or ill-conditioned"),
    ],
)
def test_preflight_checks_inventory_and_rejects_bad_directions(
    tmp_path, metadata, error
):
    pair(tmp_path)
    summary = correct_horizontal_orientation(
        tmp_path, metadata(), components=("HH1", "HH2"), preflight=True
    )

    assert summary.total_pairs == summary.failed_pairs == 1
    assert not summary.ready_pairs
    assert error in summary.issue_samples[0].error
    assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


@pytest.mark.parametrize("separate_output", [False, True])
def test_already_geographic_pairs_are_kept_or_copied(tmp_path, separate_output):
    codes = ("HHN", "HHE")
    source = tmp_path / "source"
    paths, _, _ = pair(source, angles=(0, 90), offset=1e-6, codes=codes)
    originals = [path.read_bytes() for path in paths]
    metadata = inventory((0, 90), codes=codes)
    destination = tmp_path / "output" if separate_output else None

    planned = correct_horizontal_orientation(
        source, metadata, components=codes[::-1], output_dir=destination, preflight=True
    )
    assert planned.ready_pairs == planned.no_correction_pairs == 1
    if destination is not None:
        assert not destination.exists()

    result = correct_horizontal_orientation(
        source, metadata, components=codes[::-1], output_dir=destination
    )
    assert result.total_pairs == result.ready_pairs == result.no_correction_pairs == 1
    assert result.rotated_pairs == result.tail_adjusted_pairs == 0
    assert not result.has_issues
    assert not list(source.rglob("*.orig"))
    assert [path.read_bytes() for path in paths] == originals
    if destination is not None:
        assert [
            (destination / path.relative_to(source)).read_bytes() for path in paths
        ] == originals
        rerun = correct_horizontal_orientation(
            source, metadata, components=codes, output_dir=destination
        )
        assert rerun.conflict_pairs == 1
        assert rerun.no_correction_pairs == 0


@pytest.mark.parametrize("change", ["dip", "trailing_sample", "prefix"])
def test_cardinal_azimuths_still_process_other_required_changes(tmp_path, change):
    codes = ("HHN", "HHE")
    paths, _, _ = pair(tmp_path, angles=(0, 90), codes=codes)
    if change == "trailing_sample":
        trace = obspy.read(str(paths[1]))[0]
        trace.data = np.append(trace.data, trace.data[-1])
        trace.write(str(paths[1]), format="SAC")
    metadata = inventory((0, 90), dip=0.1 if change == "dip" else 0, codes=codes)

    result = correct_horizontal_orientation(
        tmp_path,
        metadata,
        components=codes,
        output_prefix="BH" if change == "prefix" else None,
    )

    assert result.rotated_pairs == 1
    assert result.no_correction_pairs == 0
    assert result.tail_adjusted_pairs == int(change == "trailing_sample")


@pytest.mark.parametrize("separate_output", [False, True])
def test_named_axes_preserve_originals(tmp_path, separate_output):
    codes = ("HHN", "HHE")
    src = tmp_path / "source"
    paths, north, east = pair(src, angles=(35, 140), codes=codes)
    originals = [path.read_bytes() for path in paths]
    metadata = tmp_path / "stations.xml"
    inventory((35, 140), codes=codes).write(str(metadata), format="STATIONXML")
    output = tmp_path / "output" if separate_output else None

    summary = correct_horizontal_orientation(
        src,
        metadata,
        components=codes[::-1],
        output_dir=output,
    )

    assert summary.rotated_pairs == 1
    assert not summary.has_issues
    for path, raw, expected in zip(paths, originals, (north, east), strict=True):
        saved = path if separate_output else path.with_suffix(".sac.orig")
        target = output / path.relative_to(src) if separate_output else path
        assert saved.read_bytes() == raw
        trace = obspy.read(str(target))[0]
        np.testing.assert_allclose(trace.data, expected, atol=2e-7)
        assert trace.stats.sac.kuser1 == "SPORI"
    rerun = correct_horizontal_orientation(
        src,
        metadata,
        components=codes,
        output_dir=output,
    )
    assert rerun.rotated_pairs == 0
    assert rerun.conflict_pairs == int(separate_output)
    assert rerun.skipped_files == (0 if separate_output else 2)


def test_same_name_publish_failure_restores_originals(tmp_path):
    codes = ("HHN", "HHE")
    paths, _, _ = pair(tmp_path, codes=codes)
    originals = [path.read_bytes() for path in paths]
    real_link = rotation.os.link

    def link(source, destination, *args, **kwargs):
        if Path(destination) == paths[1] and Path(source).name == "1.sac":
            raise OSError("cannot publish second output")
        return real_link(source, destination, *args, **kwargs)

    with patch.object(rotation.os, "link", link):
        summary = correct_horizontal_orientation(
            tmp_path,
            inventory(codes=codes),
            components=codes,
        )

    assert summary.failed_pairs == 1
    assert summary.recovery_failed_pairs == 0
    assert [path.read_bytes() for path in paths] == originals
    assert not list(tmp_path.rglob("*.orig"))


def test_interrupted_same_name_publish_reports_backup(tmp_path):
    codes = ("HHN", "HHE")
    paths, _, _ = pair(tmp_path, codes=codes)
    backup = paths[0].with_suffix(".sac.orig")
    paths[0].rename(backup)

    summary = correct_horizontal_orientation(
        tmp_path,
        inventory(codes=codes),
        components=codes,
    )

    assert summary.has_issues
    assert any(issue.source == backup for issue in summary.issue_samples)
    assert backup.exists() and paths[1].exists()


def test_non_event_paths_and_explicit_channels(tmp_path):
    codes = ("BHX", "BH3")
    paths, north, east = pair(tmp_path, codes=codes)
    paths[0].rename(tmp_path / "first.sac")
    paths[1].rename(tmp_path / "second.sac")

    assert (
        correct_horizontal_orientation(
            tmp_path,
            inventory(codes=codes),
            components=codes,
        ).rotated_pairs
        == 1
    )

    for name, expected in (("first.BHN.sac", north), ("second.BHE.sac", east)):
        np.testing.assert_allclose(
            obspy.read(str(tmp_path / name))[0].data,
            expected,
            atol=2e-7,
        )


def test_commit_failure_rolls_back_first_output(tmp_path):
    paths, _, _ = pair(tmp_path)
    real_commit = _correction.commit_output
    calls = 0

    def commit(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("disk error")
        return real_commit(*args, **kwargs)

    with patch("seispy.waveform._correction.commit_output", commit):
        result = correct_horizontal_orientation(
            tmp_path, inventory(), components=("HH1", "HH2")
        )
    assert result.failed_pairs == 1
    assert all(p.exists() for p in paths)
    assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


def test_segments_and_pattern(tmp_path):
    paths, _, _ = pair(tmp_path)
    for code in ("HH1", "HH2"):
        put(tmp_path / "event", code, np.arange(10), START + 200, ".s02")
    result = correct_horizontal_orientation(
        tmp_path,
        inventory(),
        components=("HH1", "HH2"),
        pattern="*.HH1.*.sac",
    )
    assert result.unpaired_files == 2
    assert len(result.issue_samples) == 2
    assert all("Missing component HH2" in issue.error for issue in result.issue_samples)
    assert all(p.exists() for p in paths)
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.rotated_pairs == 2


def test_ambiguous_and_overlapping_segments(tmp_path):
    paths, _, _ = pair(tmp_path)
    for code in ("HH1", "HH2"):
        put(tmp_path / "event", code, np.arange(10), START + 50, ".s02")
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.failed_pairs == 2
    assert all(
        "Same-component segment overlap" in issue.error
        for issue in result.issue_samples
    )
    assert all("grid phase offset=" in issue.error for issue in result.issue_samples)
    assert all(p.exists() for p in paths)
    assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


def test_epoch_must_cover_entire_trace(tmp_path):
    paths, _, _ = pair(tmp_path)
    inv = inventory()
    inv[0][0][0].end_date = START + 10
    result = correct_horizontal_orientation(tmp_path, inv, components=("HH1", "HH2"))
    assert result.failed_pairs == 1
    assert "full-coverage" in result.issue_samples[0].error
    assert all(path.exists() for path in paths)


def test_sync_failure_rolls_back_outputs(tmp_path):
    paths, _, _ = pair(tmp_path)
    with patch.object(rotation, "_sync_directory", side_effect=OSError("sync error")):
        result = correct_horizontal_orientation(
            tmp_path, inventory(), components=("HH1", "HH2")
        )
    assert result.failed_pairs == 1
    assert all(path.exists() for path in paths)
    assert not list(tmp_path.rglob("*.HH[NE].*.sac"))


def test_ambiguous_pairing_preserves_all_sources(tmp_path):
    paths, _, _ = pair(tmp_path)
    duplicate = put(tmp_path / "event", "HH2", np.arange(100), segment=".duplicate")
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.unpaired_files == 3
    assert result.total_pairs == 0
    assert all("Ambiguous candidates" in issue.error for issue in result.issue_samples)
    assert all(
        str(path) in result.issue_samples[0].error for path in [*paths, duplicate]
    )
    assert "also matches" in result.issue_samples[1].error
    assert all(path.exists() for path in paths)


@pytest.mark.parametrize(
    ("rate", "offset", "extra", "reason", "phase"),
    [
        (2, 0, 0, "Different sampling rates", "n/a"),
        (1, 0.25, 0, "Start-time offset exceeds tolerance", "+250.000000000 ms"),
        (1, 0, 2, "Sample-count difference exceeds tolerance", "+0.000000000 ms"),
    ],
)
def test_incompatible_pair_diagnostic(tmp_path, rate, offset, extra, reason, phase):
    paths, _, _ = pair(tmp_path, offset=offset)
    trace = obspy.read(str(paths[1]))[0]
    trace.stats.sampling_rate = rate
    trace.data = np.append(trace.data, np.zeros(extra, dtype=np.float32))
    trace.write(str(paths[1]), format="SAC")

    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )

    assert result.unpaired_files == 2
    assert not result.total_pairs
    detail = result.issue_samples[0].error
    assert reason in detail
    assert f"grid phase offset={phase}" in detail
    assert all(str(path) in detail for path in paths)


@pytest.mark.parametrize("rate", [25, 100])
def test_microsecond_timestamp_roundoff_at_high_sample_rate(tmp_path, rate):
    paths, north, east = pair(tmp_path, offset=1e-6)
    for path in paths:
        trace = obspy.read(str(path))[0]
        trace.stats.sampling_rate = rate
        trace.write(str(path), format="SAC")
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.rotated_pairs == 1
    assert not result.has_issues
    for suffix, expected in zip("NE", (north, east), strict=True):
        output = obspy.read(str(next(tmp_path.rglob(f"*.HH{suffix}.*.sac"))))[0]
        assert output.stats.starttime == START
        assert output.stats.npts == len(expected)
        np.testing.assert_allclose(output.data, expected, atol=2e-7)


def test_larger_timestamp_offset_at_high_sample_rate_is_rejected(tmp_path):
    paths, _, _ = pair(tmp_path, offset=20e-6)
    for path in paths:
        trace = obspy.read(str(path))[0]
        trace.stats.sampling_rate = 25
        trace.write(str(path), format="SAC")
    result = correct_horizontal_orientation(
        tmp_path, inventory(), components=("HH1", "HH2")
    )
    assert result.unpaired_files == 2
    assert all(path.exists() for path in paths)


@pytest.mark.parametrize(
    ("dip", "limit", "accepted"),
    [
        (1.0, None, True),
        (-1.0, None, True),
        (1.001, None, False),
        (-1.001, None, False),
        (5.0, 5, True),
        (-5.0, 5, True),
        (5.001, 5, False),
        (-5.001, 5, False),
    ],
)
def test_horizontal_dip_limit(tmp_path, caplog, dip, limit, accepted):
    paths, north, _ = pair(tmp_path)
    originals = [path.read_bytes() for path in paths]
    kwargs = {} if limit is None else {"max_abs_dip": limit}
    summary = correct_horizontal_orientation(
        tmp_path, inventory(dip=dip), components=("HH1", "HH2"), **kwargs
    )

    assert summary.rotated_pairs == int(accepted)
    assert summary.failed_pairs == int(not accepted)
    assert [path.read_bytes() for path in paths] == originals
    if accepted:
        output = next(tmp_path.rglob("*.HHN.*.sac"))
        np.testing.assert_allclose(obspy.read(str(output))[0].data, north, atol=2e-7)
        assert "max_abs_dip" not in caplog.text
    else:
        assert not list(tmp_path.rglob("*.HH[NE].*.sac"))
        assert f"max_abs_dip={1.0 if limit is None else float(limit)}°" in caplog.text
        assert f"Dip={dip}°" in caplog.text
        assert all(str(path) in caplog.text for path in paths)


@pytest.mark.parametrize("limit", [-1, 90, float("nan"), float("inf"), True, "5"])
def test_invalid_horizontal_dip_limit(tmp_path, limit):
    with pytest.raises(ValueError, match="max_abs_dip"):
        correct_horizontal_orientation(
            tmp_path, inventory(), components=("HH1", "HH2"), max_abs_dip=limit
        )
