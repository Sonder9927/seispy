---
title: Consolidate directories
description: Merge files from several source trees by relative path with symlinks or copies.
---

# Consolidate directories

`archive.consolidate_directories(src_dirs, output_dir, ...)`

**Input:** two or more source directory trees in any layout.<br>
**Output:** their files merged below one root by relative path.

This is a generic filesystem utility. It does not read waveform contents,
parse SAC or MiniSEED headers, classify stations or events, or apply any data
format filter. Use it whenever several directory trees should share one
relative layout, including preprocessed event waveforms or continuous
waveform archives from several networks.

## Example

```python
from seispy import archive

summary = archive.consolidate_directories(
    ["data/source_a", "data/source_b"],
    "data/consolidated",
)
print(summary.succeeded, summary.symlinks_created, summary.failed)
```

The source root name is not part of the destination path. Only the path inside
each source root is kept:

```text
data/
├── source_a/
│   ├── group1/
│   │   ├── a.dat
│   │   └── b.dat
│   └── group2/
│       └── c.dat
└── source_b/
    ├── group1/
    │   └── d.dat
    └── group3/
        └── e.dat

data/consolidated/
├── group1/
│   ├── a.dat
│   ├── b.dat
│   └── d.dat
├── group2/
│   └── c.dat
└── group3/
    └── e.dat
```

Every matched file uses the same mapping:

```python
relative_path = source_file.relative_to(src_dir)
destination = output_dir / relative_path
```

Root-level files and files at any directory depth are supported. Equal relative
directories merge naturally; differently named files remain separate. Names
are never generated or renamed, and directories without a matched file are
not created. The source files themselves are never changed, moved, or removed.

## Parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `src_dirs` | required | Iterable of source roots: list, tuple, generator, or `Path.glob()` iterator. A single string or `Path` is rejected. Roots are resolved, deduplicated, and kept in first-seen input order. |
| `output_dir` | required | Output root. Created if absent; an existing tree is reused and never cleared or pruned. It must not overlap a source tree, including through symlinks. |
| `mode` | `"symlink"` | Per-file symbolic links, or independent byte copies with `"copy"`. |
| `pattern` | `"*"` | Relative-path glob selecting files. There is no format-specific default. |
| `on_conflict` | `"error"` | Policy for duplicate relative paths or an existing target: `"error"`, `"skip"`, or `"overwrite"`. |
| `max_workers` | `None` | I/O threads. `None` uses `min(5, cpu_count or 1)`; `1` is serial. |
| `max_error_samples` | `20` | Maximum number of failure details in `issue_samples`. |
| `save_report` | `True` | Write a JSON lifecycle report. `None` keeps it only for runs with issues; `False` disables it. |
| `save_log` | `True` | Write a persistent text log below the output root. |

## File matching

`pattern` is matched against each file's path relative to its own source
root with pathlib `Path.match` semantics:

- `"*"` (the default) matches every regular file and file-level symlink.
- A pattern without `/`, such as `"*.sac"`, matches a basename at any depth.
- A pattern containing `/`, such as `"group1/*.dat"`, matches that relative
  path suffix at any depth; use forward slashes for path components.
- A leading `**/` is accepted and is also tried without the prefix, so
  `"**/*.sac"` includes files directly in a source root.
- Hidden files and hidden directories are included. Patterns are tested only
  against files, not directories.

Directory-level symbolic links inside a source tree are never followed or
traversed. A file-level symlink whose target is a regular file is a valid
candidate; its resolved canonical target is used. A broken or unresolvable
source symlink is recorded as a failure (`broken_source_symlink`) rather than
silently ignored. Sockets, FIFOs, devices, and other special files are ignored.

## Symlink and copy modes

### Symbolic links (default)

`mode="symlink"` creates one symbolic link for each matched file. Output
directories are real directories; only files are links. Link targets are
normalized absolute paths. If the source file is itself a symlink, the new
link points directly to its real target instead of building an extra link
chain. A destination that already resolves to the same source file is left
unchanged. A failed `os.symlink` is reported as a failure and is never
silently converted to a copy.

!!! warning "Symbolic links are not independent data copies"
    Editing file content through an output symlink can modify the original
    source file. Use `mode="copy"` when downstream processing will change
    data.

### Independent copies

`mode="copy"` uses `shutil.copy2()` to copy the actual file content and
preserve metadata where the platform allows it. When the source is a symlink,
the real file content is copied. Each copy is staged at a temporary path in
the destination directory and committed atomically: a failed copy leaves no
partial destination. Existing destination symlinks are replaced as links
themselves when `on_conflict="overwrite"` is used; the file they point to is
never written through.

## Conflicts and incremental runs

| Situation | `on_conflict="error"` | `on_conflict="skip"` | `on_conflict="overwrite"` |
| --- | --- | --- | --- |
| Several sources map to a new destination | Raises before writing | Keeps the first source in `src_dirs` order | Keeps the last source in `src_dirs` order |
| Destination already exists | Raises before writing | Preserves the existing destination | Replaces the existing file or link itself |
| Destination is already correct | No conflict; unchanged | No conflict; unchanged | No conflict; unchanged |
| File versus directory structure | Raises | Raises | Raises |

The default `error` policy completes scanning and conflict analysis first and
raises `ValueError` before any destination file is written when a conflict is
found. `skip` preserves existing data. `overwrite` replaces only a file or a
symbolic link, never a directory, and never modifies the source file.
Conflicts that cannot be resolved by policy, such as one source file `group1`
against another source's `group1/data.dat`, always raise without deleting or
replacing the directory structure.

Repeating the same call is incremental:

```python
first = archive.consolidate_directories(
    ["data/source_a", "data/source_b"], "data/consolidated",
)
second = archive.consolidate_directories(
    ["data/source_a", "data/source_b"], "data/consolidated",
)
assert second.symlinks_created == 0
assert second.unchanged == second.succeeded

# Add new inputs without touching already-satisfied destinations.
incremental = archive.consolidate_directories(
    ["data/new_source"], "data/consolidated", on_conflict="skip",
)
```

A symlink that already points to the same canonical source is unchanged. In
copy mode an existing regular destination is compared byte for byte; equal
content is unchanged and is not copied again. Different content is a conflict.
Only existing destinations are content-compared; new files are never hashed in
advance. New relative paths can be added to an existing output tree. Files
already in `output_dir` that this run does not address are never deleted, so
the function is not a mirror or synchronization tool.

## Parallel execution

All filesystem work is I/O-bound and uses a bounded `ThreadPoolExecutor`, not
processes. Set `max_workers=1` for serial execution or choose a larger thread
count; `None` follows the project default of `min(5, cpu_count or 1)`. At most
`2 * max_workers` tasks are pending at once. Each destination has exactly one
write task before execution begins, so conflict priority and the final result
are deterministic in both serial and parallel modes. Threads may create a
shared destination parent directory concurrently.

```python
summary = archive.consolidate_directories(
    ["data/net1/events_deconvolved", "data/net2/events_corrected"],
    "data/events",
    pattern="*.sac",
    max_workers=8,
)
```

## Path safety

- `output_dir` may not equal a source root, live inside one, contain one, or
  overlap any of them through a symbolic link. Paths are resolved before this
  check; it is not a string-prefix comparison.
- Every existing ancestor of a destination must be a real directory. A symlink
  ancestor inside the output tree is rejected instead of followed, preventing
  writes outside `output_dir`.
- Existing output directories and special files are never removed or replaced
  by a file. File-versus-directory conflicts always raise.
- Source files are never modified, moved, or deleted. Copies use a temporary
  file beside the destination and an atomic commit; failed copies are cleaned
  up without leaving a partial target.
- The run log and report are reserved paths under `output_dir/logs`; a matched
  source path that would collide with them is rejected before writing.

## Summary, reports, and logs

`ConsolidateDirectoriesSummary` accounts for matched source files:

```text
total == matched_files == succeeded + skipped + failed
```

`succeeded` includes destinations written or already in the required state;
`unchanged` is the subset needing no write. `skipped` counts candidates
displaced by conflict priority and existing destinations preserved by `skip`.
`failed` includes broken source symlinks and write failures. `conflicts`
counts destination paths where a policy decision was needed.
`scanned_files` counts regular files and file-level symlinks seen before
matching; `unique_destinations` counts distinct destination paths. Failure
details are capped by `max_error_samples` in `issue_samples`; `error_counts`
and the run log count every failure by reason code.

By default the shared batch layout is used:

```text
<output>/logs/consolidate-directories-<run_id>.log
<output>/logs/reports/consolidate-directories-<run_id>.json
```

Set `save_report=False` or `save_log=False` to disable either artifact. For a
run with multiple source roots, reports list `source_dirs` and leave
`src_path` as `null`; a single-source run records that root as `src_path`.
See [Batch reports and logs](batch-reports.md) for lifecycle and status details.

## Combine with event selection

`archive.consolidate_directories` and `event.select_event_waveforms` are
independent public functions that compose naturally. First merge network event
trees by relative path, then apply event-waveform selection criteria and write
a separate selected dataset:

```python
from pathlib import Path

from seispy import archive, event

archive.consolidate_directories(
    src_dirs=Path("data").glob("*/events_deconvolved"),
    output_dir="data/events",
    pattern="*.sac",
    mode="symlink",
)

summary = event.select_event_waveforms(
    src="data/events",
    output_dir="data/events_selected",
    pattern="*.BHZ.*.sac",
    distance_deg=(30, 90),
    depth_km=(0, 70),
    mode="symlink",
    max_workers=8,
)
```

Both stages share low-level symlink, copy, conflict, safety, and bounded-thread
primitives, but the scientific filter belongs only to
`event.select_event_waveforms`. In the workflow above, consolidated files link
to the original network waveforms and selected files link directly to those
same final original files, not through the intermediate `data/events` tree.
Deleting `data/events` therefore leaves the selected links valid while the
originals remain. See [Select event waveforms](select-events.md) for the full
filtering contract, output-mode table, and data-safety notes.

[See the interface reference →](../api/archive.md#directory-consolidation)

For the full multi-network event pipeline, including event filtering and
actual decimation or trimming results, see the
[storage-efficient waveform workflow](storage-efficient-workflow.md).
