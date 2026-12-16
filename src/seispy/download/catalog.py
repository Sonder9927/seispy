"""Download earthquake catalogs from FDSN providers."""

from pathlib import Path
from typing import Any, Literal

import pandas as pd
from obspy import UTCDateTime
from obspy.clients.fdsn import Client


def download_earthquake_events(
    starttime: Any,
    endtime: Any,
    output_csv: str | Path | None = None,
    *,
    client: str = "USGS",
    **query: Any,
) -> pd.DataFrame:
    """Download and normalize an earthquake catalog from an FDSN service.

    Args:
        starttime: Start of the query as an ObsPy-compatible time value.
        endtime: End of the query as an ObsPy-compatible time value.
        output_csv: Optional destination for the normalized catalog.
        client: ObsPy FDSN client name or service URL.
        **query: Additional filters accepted by ``Client.get_events``.

    Returns:
        A time-sorted data frame with origin, depth in kilometers, magnitude,
        and magnitude type.

    Examples:
        ```python
        events = download_earthquake_events(
            "2025-01-01", "2025-02-01", minmagnitude=5.5
        )
        "time" in events.columns
        # => True
        ```
    """
    catalog = Client(client).get_events(
        starttime=UTCDateTime(starttime), endtime=UTCDateTime(endtime), **query
    )
    rows = []
    for event in catalog:
        origin = event.preferred_origin() or (
            event.origins[0] if event.origins else None
        )
        magnitude = event.preferred_magnitude() or (
            event.magnitudes[0] if event.magnitudes else None
        )
        if origin is None or magnitude is None:
            continue
        rows.append(
            {
                "time": origin.time.datetime,
                "longitude": origin.longitude,
                "latitude": origin.latitude,
                "depth": origin.depth / 1000 if origin.depth is not None else None,
                "mag": magnitude.mag,
                "magnitude_type": magnitude.magnitude_type,
            }
        )
    frame = pd.DataFrame(rows)
    if not frame.empty:
        frame["time"] = pd.to_datetime(frame["time"], utc=True)
        frame = frame.sort_values("time").reset_index(drop=True)
        frame["time"] = frame["time"].dt.strftime("%Y-%m-%dT%H:%M:%S.%f").str[:23] + "Z"
    if output_csv is not None:
        path = Path(output_csv)
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_csv(path, index=False, encoding="utf-8")
    return frame


def filter_earthquake_events(
    events: pd.DataFrame | str | Path,
    output_csv: str | Path | None = None,
    *,
    min_interval: float = 3600,
    keep: Literal["first", "largest", "isolated"] = "isolated",
) -> pd.DataFrame:
    """Select events by origin-time separation.

    Args:
        events: Data frame or CSV path with a UTC-compatible time column.
        output_csv: Optional destination for the selected catalog.
        min_interval: Minimum separation in seconds, defaulting to one hour.
            Must be positive and finite.
            Events exactly at the threshold are allowed.
        keep: "isolated" (default) rejects both members of every close pair in the
            original catalog. "first" gives earlier events priority. "largest"
            prioritizes higher mag values, breaking ties by earlier time.

    Returns:
        A time-sorted copy with all original columns and a fresh index.
    """
    if keep not in ("first", "largest", "isolated"):
        raise ValueError("keep must be 'first', 'largest', or 'isolated'")
    if min_interval is None:
        raise TypeError("min_interval must be a number, got None")
    if not 0 < min_interval < float("inf"):
        raise ValueError("min_interval must be positive and finite")

    if isinstance(events, pd.DataFrame):
        frame = events.copy()
    else:
        try:
            frame = pd.read_csv(events, dtype={"time": str})
        except pd.errors.EmptyDataError:
            frame = pd.DataFrame()

    if not frame.empty:
        times = pd.to_datetime(frame["time"], format="mixed", utc=True)
        if times.isna().any():
            raise ValueError("time must not contain missing values")
        order = times.argsort(kind="stable")
        frame = frame.iloc[order].reset_index(drop=True)
        times = times.iloc[order].reset_index(drop=True)
        gap = pd.Timedelta(seconds=min_interval)
        if keep == "isolated":
            close = times.diff() < gap
            frame = frame.loc[~(close | close.shift(-1, fill_value=False))]
        else:
            priority = frame.index
            if keep == "largest":
                priority = pd.to_numeric(frame["mag"]).sort_values(
                    ascending=False, kind="stable"
                ).index
            # Block the open interval around each accepted origin.
            blocked = bytearray(len(frame))
            selected = []
            for i in priority:
                if blocked[i]:
                    continue
                selected.append(i)
                start = times.searchsorted(times.iat[i] - gap, side="right")
                stop = times.searchsorted(times.iat[i] + gap, side="left")
                blocked[start:stop] = bytes([1]) * (stop - start)
            frame = frame.iloc[sorted(selected)]

    frame = frame.reset_index(drop=True)
    if output_csv is not None:
        path = Path(output_csv)
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_csv(path, index=False, encoding="utf-8")
    return frame
