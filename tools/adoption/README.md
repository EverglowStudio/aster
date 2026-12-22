# Two-reader release sampler

Run the workspace paired sampler on dedicated checkouts of Aster at
`127238cc` and the candidate with each checkout's own locked dependencies.

```sh
python3 "$SAMPLER" aster "$OLD" "$NEW" "$RESULTS" --justfile "$WORKSPACE/justfile"
```

The sampler appends the matching module fragment and `two_readers.rs` to
each UI module in the disposable build tree, and increments one relaxed
counter in its real `Feature::view`. It restores the original files after
building. Never run it concurrently with edits or builds of those checkouts.
Use `--probes PATH` if the candidate checkout predates these files.

Both readers consume the initial frame. A request for the next page when
there is no cursor leaves the empty Window, Panel or Browser unchanged.
Every sample checks that no read or fact was produced. A final refresh and
close must deliver real work, wake both readers and retire the slot. No
network or host renderer participates. The checks concern these empty page
inputs only. Projection counts include the readers. Timings split synchronous
dispatch (including its projection) from two immediate polls. Both include
probe overhead. No encoding occurs, so encoded bytes are inapplicable.

Each process discards 1,000 warmups and reports 10,000 observations by
default. Three pairs alternate old/new, new/old, old/new. The JSON records
include raw samples and per-process p50, nearest-rank p95, min, max, sum,
population standard deviation and, where available, whole-process peak RSS.
Peak RSS includes setup, the result vector and teardown. It cannot identify
per-operation allocations. Compare per-pair changes against baseline spread.
