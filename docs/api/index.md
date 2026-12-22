# Interface reference

The public interface is grouped by processing domain. Each page gives exact
parameters, return models, error behavior, and source links. Start with a
[workflow recipe](../index.md#find-an-example) if you do not yet know which function
fits your task.

For the recommended low-storage multi-network event sequence, start with the
[storage-efficient waveform processing workflow](../recipes/storage-efficient-workflow.md).

- [Archive](archive.md): generic directory consolidation and result models
- [Download](download.md): FDSN inventories, events, and waveforms
- [Inventory](inventory.md): station metadata analysis and manipulation
- [Waveforms](waveform.md): archival, conversion, coverage, merging, SAC headers, and corrections
- [Deconvolution](deconvolution.md): instrument-response removal
- [Decimate](decimate.md): phase-preserving file-batch decimation
- [Events](event.md): catalog preparation, event selection, and event cutting
- [MCMC](mcmc.md): grid initialization and result collection

Use `help(object)` in Python for the same signatures and docstrings without
starting the documentation server.
