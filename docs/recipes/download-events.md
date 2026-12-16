---
title: Download an earthquake catalog
description: Query FDSN events and save a filtered SeisPy CSV.
---

# Download an earthquake catalog

<a id="interface"></a>

`download.download_earthquake_events(starttime, endtime, output_csv=None, ...)`

`download.filter_earthquake_events(events, output_csv=None, *, min_interval=3600, keep="isolated")`

**Input:** time range plus optional magnitude and geographic selectors.<br>
**Output:** a normalized event `DataFrame` and CSV for header formatting or
event-window cutting.

## Recommended workflow

For event-window cutting, download the catalog into memory and pass it to
`filter_earthquake_events`. Set `output_csv` only on the filtering call so
downstream steps read the selected events.

By default, `keep="isolated"` removes both events in every pair less than
one hour apart in the downloaded catalog. Events exactly one hour apart
are allowed. To change the interval, set `min_interval` in seconds.

```python
from seispy import download

raw_events = download.download_earthquake_events(
    "2025-01-01",
    "2025-02-01",
    client="USGS",
    minmagnitude=5.5,
    minlatitude=-50,
    maxlatitude=-30,
    minlongitude=160,
    maxlongitude=180,
)

events = download.filter_earthquake_events(
    raw_events, output_csv="data/catalog/events.csv"
)
print(events[["time", "longitude", "latitude", "depth", "mag"]].head())
```

## Result

The returned data frame and CSV contain normalized UTC time, longitude,
latitude, depth in kilometers, magnitude, and magnitude type.

## Next step

Use the catalog with [Cut event windows](cut-events.md) or
[Format SAC headers](format-headers.md).

[Download parameters](../api/download.md#download-earthquake-events) ·
[Filter parameters](../api/download.md#filter-earthquake-events)
