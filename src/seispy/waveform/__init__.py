"""Lazy waveform preparation and processing interfaces."""

from importlib import import_module

_EXPORTS = {
    "rename_channels": ("seispy.waveform.channel_rename", "rename_channels"),
    "ChannelRenameSummary": ("seispy.waveform.channel_rename", "ChannelRenameSummary"),
    "ChannelRenameIssue": ("seispy.waveform.channel_rename", "ChannelRenameIssue"),
    "correct_horizontal_orientation": (
        "seispy.waveform.horizontal_orientation",
        "correct_horizontal_orientation",
    ),
    "HorizontalOrientationSummary": (
        "seispy.waveform.horizontal_orientation",
        "HorizontalOrientationSummary",
    ),
    "HorizontalOrientationIssue": (
        "seispy.waveform.horizontal_orientation",
        "HorizontalOrientationIssue",
    ),
    "correct_clock_drift": ("seispy.waveform.clock", "correct_clock_drift"),
    "correct_orientation": ("seispy.waveform.orientation", "correct_orientation"),
    "CorrectionSummary": ("seispy.waveform._correction", "CorrectionSummary"),
    "CorrectionIssue": ("seispy.waveform._correction", "CorrectionIssue"),
    "DailyMergeSummary": ("seispy.waveform.merge", "DailyMergeSummary"),
    "archive_waveforms": ("seispy.waveform.archiving", "archive_waveforms"),
    "WaveformArchiveIssue": (
        "seispy.waveform.archiving",
        "WaveformArchiveIssue",
    ),
    "WaveformArchiveSummary": (
        "seispy.waveform.archiving",
        "WaveformArchiveSummary",
    ),
    "convert_mseed_to_sac": ("seispy.waveform.conversion", "convert_mseed_to_sac"),
    "waveform_coverage": ("seispy.waveform.coverage", "waveform_coverage"),
    "scan_waveform_coverage": (
        "seispy.waveform.coverage",
        "scan_waveform_coverage",
    ),
    "summarize_waveform_coverage": (
        "seispy.waveform.coverage",
        "summarize_waveform_coverage",
    ),
    "plot_waveform_coverage": (
        "seispy.waveform.coverage",
        "plot_waveform_coverage",
    ),
    "WaveformCoverageReport": (
        "seispy.waveform.coverage",
        "WaveformCoverageReport",
    ),
    "WaveformLayout": ("seispy.waveform.coverage", "WaveformLayout"),
    "CanonicalArchiveLayout": (
        "seispy.waveform.coverage",
        "CanonicalArchiveLayout",
    ),
    "DeconvolvedLayout": ("seispy.waveform.coverage", "DeconvolvedLayout"),
    "WaveformConversionIssue": (
        "seispy.waveform.conversion",
        "WaveformConversionIssue",
    ),
    "WaveformConversionSummary": (
        "seispy.waveform.conversion",
        "WaveformConversionSummary",
    ),
    "decimate_waveforms": ("seispy.waveform.decimation", "decimate_waveforms"),
    "DecimationIssue": ("seispy.waveform.decimation", "DecimationIssue"),
    "DecimationSummary": ("seispy.waveform.decimation", "DecimationSummary"),
    "format_sac_headers": ("seispy.waveform.headers", "format_sac_headers"),
    "SacHeaderIssue": ("seispy.waveform.headers", "SacHeaderIssue"),
    "SacHeaderSummary": ("seispy.waveform.headers", "SacHeaderSummary"),
    "merge_waveforms_by_day": ("seispy.waveform.merge", "merge_waveforms_by_day"),
    "TraceFilter": ("seispy.waveform.integrity", "TraceFilter"),
    "filter_waveforms": ("seispy.waveform.filtering", "filter_waveforms"),
    "WaveformFilterIssue": (
        "seispy.waveform.filtering",
        "WaveformFilterIssue",
    ),
    "WaveformFilterSummary": (
        "seispy.waveform.filtering",
        "WaveformFilterSummary",
    ),
}


def __getattr__(name: str):
    try:
        module_name, attribute = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))


__all__ = list(_EXPORTS)
