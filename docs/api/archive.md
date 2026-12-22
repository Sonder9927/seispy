# Archive interface

`seispy.archive` contains waveform identity helpers and the generic directory
consolidation interface. Directory consolidation uses relative filesystem paths
only: it does not inspect waveform formats, headers, samples, or seismic
metadata.

It is the generic organization stage of the recommended
[storage-efficient waveform workflow](../recipes/storage-efficient-workflow.md).

## Directory consolidation

::: seispy.archive.consolidate_directories

## Result models

::: seispy.archive.ConsolidateDirectoriesSummary

::: seispy.archive.ConsolidateDirectoriesIssue
