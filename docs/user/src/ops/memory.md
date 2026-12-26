# Memory Tuning

Clinker is designed to be a good neighbor on shared servers. Rather than consuming all available memory, it works within a configurable budget and reaches for back-pressure or disk spill before it runs out.

## What the budget measures

Memory attribution and process RSS measure different things. Clinker samples
RSS to detect pressure, while individual operators report the data they retain.
Allocator overhead, thread stacks, native I/O workspace and startup allocations
also contribute to RSS. Setting a budget therefore does not promise that the
process's resident size will always equal its accounted data size.

CSV input decoding and output preparation use the run's finite resource budget.
Growing decoded cells, owned record values and retained document metadata carry
their accounting with them until the last owner releases the allocation. Output
policy, schema mappings, captured headers and prepared operation storage are
also admitted before allocation. Replacing a buffer accounts for both old and
new storage while they overlap; sharing a value does not release its charge.

An operation that cannot obtain its working memory fails as a resource error.
CSV does not silently truncate a large cell, impose a separate authored cell-size
limit, or treat resource refusal as a record eligible for the DLQ. An explicitly
configured spill location can hold prepared output bytes, but cell rendering and
metadata still require memory. See [output preparation](storage.md#output-preparation).

This is not a whole-process allocation or constant-memory guarantee. The CSV
parser's raw buffers and the intermediate JSON tree used to parse JSON-encoded
cells remain outside this admission boundary. Unchanged format readers and
later legacy record copies also have separate or incomplete accounting.
Source and Combine paths can still retain whole inputs; input-sized
residency remains tracked in [#1183](https://github.com/rustpunk/clinker/issues/1183).
A successful small fixture does not establish that a larger input fits. The
existing YAML and CLI tuning controls below remain the controls for this budget.

## The `memory:` block

All pipeline-level memory tuning lives under a single optional block:

```yaml
pipeline:
  name: my_pipeline
  memory:
    limit: "1G"          # optional — defaults to 512M
    backpressure: pause  # optional — defaults to pause
```

The entire block is optional. A pipeline with no opinions about memory writes nothing:

```yaml
pipeline:
  name: my_pipeline
```

…and gets the runtime defaults (512 MB hard limit, `backpressure: pause`).

Individual fields are also optional. Setting just one is fine:

```yaml
pipeline:
  name: my_pipeline
  memory:
    limit: "2G"
```

## Setting the memory limit

**CLI flag (highest priority):**

```bash
clinker run pipeline.yaml --memory-limit 512M
```

**YAML config:**

```yaml
pipeline:
  memory:
    limit: "512M"
```

When `--memory-limit` is passed it overrides `pipeline.memory.limit` for that run; omit the flag and the YAML value applies unchanged, falling back to the 512 MB default only when neither is set. An empty or whitespace-only flag value — as an ops wrapper produces when it forwards an unset variable, so `--memory-limit "$CLINKER_MEM"` expands to `--memory-limit ""` — is treated exactly like omitting the flag: the YAML value (or default) applies, rather than the run aborting. Suffixes are **binary (1024-based)**: `K` = 1024 bytes, `M` = 1024², `G` = 1024³; a bare integer is bytes. (This differs from the **decimal** `KB`/`MB`/`GB` used by `min_size`/`max_size`, which are 1000-based.)

**Default:** 512 MB.

**Invalid values:** the two entry points treat a malformed limit differently.
An empty or unparseable `memory.limit` *in the YAML* (for example a stray
non-numeric value) falls back to the 512 MB default. A *non-empty* malformed
`--memory-limit` *flag*, by contrast, is rejected up front with a config error
that names `--memory-limit` and echoes the value you passed — so a typo such as
the decimal `4GB` (the binary suffix is `4G`) fails loudly instead of silently
collapsing to the default and shrinking a larger budget set in your YAML. (An
empty or whitespace-only flag value is not malformed: it is treated as if the
flag were omitted, as noted above.)
Either way, a value whose size is well-formed but too large to represent — its
scaled byte count exceeds the maximum a 64-bit counter can hold — is rejected
rather than wrapping to a small budget (the YAML overflow error names
`memory.limit`; the flag overflow error names `--memory-limit`). Pick a limit
that fits your host's real memory.

A well-formed but *undersized* value is a different case: it is not a malformed
flag, so it clears the boundary check, and whether it aborts the run depends on
the `backpressure` policy. Under a producer-pausing policy (`pause`, the
default, or `both`) a value below the process's baseline resident memory is
rejected at startup by the budget gate as `E312`. Under the non-pausing `spill`
policy that startup gate does not fire: the run proceeds and relies on spilling
to stay within the budget rather than aborting. Because `--memory-limit` simply
populates `pipeline.memory.limit`, that `E312` — which names the limit and
echoes the offending byte value — refers to the same limit you passed via the
flag.

## Choosing a backpressure policy

When memory use approaches the limit (the soft threshold is 80 % of `limit`), something has to give up memory. The `backpressure` knob chooses what:

| Value | Behavior |
|-------|----------|
| `pause` (default) | Where possible, pause an upstream reader so it stops producing until pressure eases; when a paused reader is about to be needed, first spill downstream state and then proceed, so a pause never stalls the run. |
| `spill` | Never pause a producer — always free memory by spilling a stage to disk. |
| `both` | Pause where possible, otherwise spill whichever stage a spill would free the most memory from. |

`pause` is the right default for most pipelines: pausing a fast Source feeding a slow downstream stage is cheaper than writing its buffered records to disk. Reach for `spill` or `both` only when you have a specific reason to prefer a different posture — for example, `both` when one large stage dominates the budget and you want it spilled first.

### How pause and resume work

Under `pause` (and `both`), a producer paused because memory crossed the soft threshold is **resumed automatically once memory recedes** — it is never left parked. Pause and resume use two watermarks to avoid flapping (a *hysteresis band*):

- **Pause** when the memory charged to the run's state rises above the **soft threshold**, `0.80 × limit`.
- **Resume** when it falls back below the lower **resume watermark**, `resume_threshold × limit` (default `0.70 × limit`).

Both decisions read the bytes the engine has charged for the records and buffers the run holds, not the process's total memory, so memory the process holds for other reasons never pauses a reader. Between the two watermarks nothing changes, so a normal batch-to-batch swing in memory cannot make a producer flap between paused and resumed on every poll.

A paused reader also never blocks the run. When the engine reaches a stage that needs a paused reader's records, it first sheds reclaimable downstream state to disk and then resumes the reader and proceeds — so `pause` throttles producers under pressure but degrades to spill-and-continue at the point it would otherwise wait, rather than stalling.

### `resume_threshold`

`resume_threshold` tunes the low watermark of that band, as a fraction of the hard `limit`:

```yaml
pipeline:
  memory:
    limit: "1G"
    resume_threshold: 0.65   # optional — defaults to 0.70
```

- **Default:** `0.70` (omit the field to take it).
- **Valid range:** strictly greater than `0` and strictly less than the `0.80` soft threshold, so the resume point always sits below the pause point. A value outside `(0, 0.80)` — including `0.0`, a negative, or anything `≥ 0.80` — is rejected at plan time with `E324`. A misspelled key is rejected as an unknown field.
- **Lower** widens the band: a paused producer stays paused longer (smoother, but slower to re-open).
- **Higher** narrows the band: faster to re-open, but more prone to flapping.

Only the pausing policies (`pause`, `both`) use this watermark; under `spill` no producer is ever paused, so it has no effect.

## Streaming batch size (`batch_size`)

`pipeline.batch_size` sets how many events (records plus document-boundary punctuations) a streaming-eligible stage hands off to its downstream consumer at a time over a back-pressured channel. For a Source handing its records straight to a Sink, Aggregate or hash Combine, and for a fused stage (Source → Transform → Sink, Merge.interleave of Sources), it bounds the in-flight working set to one batch rather than the whole stage, because the stage pulls records off a live upstream channel without ever building a full result. The other streaming stages build their full result first and stream it in batches; there the knob sizes only the inter-stage slice, not the producer's footprint. The knob is optional; omit it to use the built-in default of 2048 events. See [Streaming vs. Blocking Stages](streaming-vs-blocking.md) for the distinction.

```yaml
pipeline:
  name: orders_rollup
  batch_size: 1024          # optional; default 2048
```

A per-transform override is available on a Transform's `config.batch_size` (see [Transform Nodes](../nodes/transform.md#batch-size-batch_size)); it takes precedence over the pipeline value for that one stage. A `batch_size` of `0` is rejected at config load. The knob affects only the memory *profile* of streaming stages, never their output — blocking stages (sort, hash Aggregate, Combine build side) ignore it and continue to fully materialize. See [Streaming vs. Blocking Stages](streaming-vs-blocking.md) for the full model.

## Behavior under memory pressure

You don't manage memory by hand — the engine does it within the budget you set. What this means in practice:

- **Spillable stages always complete if disk space is available, regardless of input size.** When a blocking stage (sort, hash Aggregate, a grace hash or range Combine) outgrows the budget, it spills to disk instead of failing.
  - **An in-memory equal-ids Combine does not spill.** The planner picks the in-memory hash join or the disk-spilling grace hash join from its size estimate before the run starts. If an in-memory join's build side outgrows the budget, the run fails with `E310` ([#1337](https://github.com/rustpunk/clinker/issues/1337)). Set `strategy: grace_hash` on a Combine whose build side may not fit; see [Combine Nodes](../nodes/combine.md#strategy-hint).
  - **Range and equality+range Combine also spill.** A Combine whose `where:` joins the two inputs on an inequality (`<`, `<=`, `>`, `>=`) — a pure band join such as `orders.amount >= bands.lo and orders.amount < bands.hi`, or an equality-plus-range join such as `orders.region == bands.region and orders.amount >= bands.lo` — runs the block-band strategy, which is spill-bounded on both axes: it external-sorts each input side to disk and accumulates its matched output in a spillable sort as well, so it completes on inputs and result sizes larger than the budget. When an equality key is present, records are grouped by that key (via its hash) before the range walk and only same-key pairs are joined; a single very common key is spread across many disk-backed blocks and joined a bounded pair at a time, so even a heavily skewed key stays within the budget. The join still fails with `E310` only as a last resort — when a single indivisible unit of work (one pair of input blocks plus the join's scratch arrays) cannot fit the limit even on its own. If you hit that, give the pipeline more headroom or narrow the predicate.
- **Performance degrades gracefully.** Under pressure you'll see slower execution and possibly disk I/O — not a crash.
- **Reaching the limit makes room first.** When a node asks for memory that does not fit beside what the run already holds, the engine first spills to disk the state that can be written there, and the run fails with `E310` only when that frees nothing. Pausing a Source is separate from this: under `pause` (the default) or `both` it happens when the run's memory passes the soft threshold (see [How pause and resume work](#how-pause-and-resume-work)), and a pause frees nothing the run already holds. A few requests are refused without that attempt, and their report says `reclaim: none attempted`: a request made where the engine cannot spill the run's state (a Source reading ahead, output staged for writing, or a join matching its rows on a thread of its own), one piece of a step's state that is larger than the whole limit, and Cull's per-group decisions. The report names the node that needed memory and what for, lists the largest holders of memory by node with what each holds and whether it can spill, says what the engine tried and freed, and prints the smallest `memory.limit` that would have granted the request, in both the YAML and `--memory-limit` spellings. That figure is a floor, not a target: later stages may need more. Some long-running steps (such as a join matching its rows) also stop when the process's own memory, as the operating system reports it, passes `memory.limit`; that `E310` headline says `process memory peaked at ... resident`, gives what the run had charged beside it, and suggests the process reading rounded up.
- **Shared handoff buffers spill and re-scan sequentially.** A stage that fans out to several consumers, or feeds a composition input port, records the exact reader count for each output port and may spill that shared slot like any other materialized buffer. Readers run one at a time over immutable backing; spilled and mixed buffers open one file at a time for each scan, and the final reader takes the authoritative slot. Clinker never pre-forks one copy per destination. A downstream node that must collect the scan into memory at once asks for that memory before allocating it; the engine first spills other buffered rows to make room. If that frees nothing, the run fails with `E310` naming that node, with its request shown as `rows collected for a full scan`; a composition call that loads back the rows it was handed, after they spilled, shows its request as the `rows buffered between` the node that produced them and the call. More spill space can keep the shared backing off-heap, but it cannot eliminate an individual operator's required resident working set.
- **One oversized correlation group trips `E310` in [Reshape](../nodes/reshape.md#limits) and [Cull](../nodes/cull.md#limit-a-single-group-must-fit-the-finalize-budget).** Both apply their rules to a *whole* group at once, so a group must fit the budget at finalize even though cross-group and ingest-time peaks spill. A group larger than `memory.limit` has no in-budget representation, so the run fails with `E310` naming the node and saying that one request needs more than the limit can hold, so spilling cannot help. The report names the group by the Source and row number of its first row, never by its key value; when that first row was not read from a Source (a row an earlier node made), there is no Source to name it by, and the report has no group line. Raising `memory.limit` to at least the limit the report prints is the only fix that leaves your output unchanged (finalize also holds the run's other groups, so that figure is a floor, not a target). Dropping unread columns in an upstream Transform also shrinks the group, but both nodes write every input column through, so those columns leave the output too. **Do not narrow `partition_by` to clear it** — that key defines the group the rules evaluate over, so a narrower key makes the run succeed by changing your results. Both nodes also hold per-group bookkeeping that is `O(distinct groups)` and cannot spill — the spill path evicts buffered *records*, never group entries — but they handle an extreme partition cardinality differently, and the difference is the diagnostic you get:

  - **Cull fails loud.** Its in-memory drop-decision state is combined with the run's other live charged memory and checked against the budget on every admission, so a cardinality that would breach `memory.limit` fails with `E310` naming the Cull node's `decision state`.
  - **Reshape has no such gate.** Its group map and group-order list grow with the distinct-group count unchecked, so a high-cardinality Reshape can be OOM-killed rather than reporting `E310`; the resulting status is platform-dependent. Keep the group count well within the budget on a Reshape; there is no engine check to catch it for you. This gap is tracked in [#1027](https://github.com/rustpunk/clinker/issues/1027).
- **`clinker explain --code E310` covers every kind of state.** The report names each holder's state the way the explain page does — `join build side`, `group state`, `decision state`, `rows held for Reshape groups`, `rows held for Cull groups`, `window index`, `rows buffered between` two nodes, `rows collected for a full scan`, `rows held between` two nodes `for commit`, `held failing rows of a failed document`, `rows held until their document is decided` — and its `remedy:` line points at the page's section for the largest holder that cannot spill. A Source is never that holder: the rows it has read never count as state that cannot spill, while it reads or after it has finished reading (they then show as memory not held by any one node), because spilling the steps that hold them frees them.
- **A Reshape partition value it cannot key is folded into the null group, silently.** Where Cull aborts on an array or map `partition_by` value, Reshape groups that record under `null` — alongside every record whose partition column is missing, explicitly null, or an empty string — and the run exits 0. A `NaN` is not among them: in both nodes every `NaN` is one group of its own. Nothing in the output marks the merge, so if any of those shapes can occur in your partition column, normalize or filter it in an upstream Transform. See [Values Reshape cannot key](../nodes/reshape.md#values-reshape-cannot-key).
- **These are limits, not bugs.** Every case above is an ordinary operational condition with a documented code, so it reports through `E310` rather than as an internal error. Four conditions do still present as an `internal error` today despite being about your data or your host, not an engine defect:
  - an array or map value in a **Cull** `partition_by` column (Reshape folds these into the null group instead, per the bullet above);
  - a runtime data error inside a Cull `drop_group_when` expression;
  - a runtime data error inside a Reshape rule's `when`, `mutate.set`, or `synthesize` expression — the direct analogue of the Cull case above. Like it, this aborts the run rather than routing the record to the dead-letter queue, even under `strategy: continue`;
  - a spill read/write failure in a Reshape or Cull group buffer, including the spill volume filling up; [#1021](https://github.com/rustpunk/clinker/issues/1021) tracks preserving its spill diagnostic and exit classification.

  Any other `internal error` is a Clinker defect worth reporting.

Some stages **stream** (they hold only a small in-flight slice of records) and some **materialize** (they hold a whole stage's worth before emitting). `clinker run --explain` annotates each node with `buffer: streaming` or `buffer: materialized` so you can see which stages will dominate the budget before you run. See [Streaming vs. Blocking Stages](streaming-vs-blocking.md) for which is which.

## Dead-letter output

Dead-lettered rows are not collected in memory until the run ends. Each row
is formatted under its DLQ file's header, which is fixed when the pipeline
compiles, and written straight into a staged copy of that file. Each open DLQ
file costs one fixed 64 KiB write buffer, and the number of DLQ files is fixed
by the pipeline. Apart from the held failures described below, a run whose
every row fails therefore uses about as much memory for dead letters as a run
where none do. That is why the DLQ writers are not charged to the memory
budget: they do not grow with input.

What does grow with failures is the DLQ files themselves, and they are
bounded by disk: free space at the staging location, and the publication
attempt's byte ceiling (`storage.publication.max_attempt_bytes`). To stop a
run before it produces a large DLQ, set a breaker: `dlq.max_rate` and
`dlq.per_source.<name>.max_rate` (E315/E316), or `type_error_threshold`
(E368). See
[How DLQ output is written](../pipelines/error-handling.md#how-dlq-output-is-written),
[Bounding how much can dead-letter](../pipelines/error-handling.md#bounding-how-much-can-dead-letter)
and [How the DLQ columns are chosen](../pipelines/error-handling.md#how-the-dlq-columns-are-chosen).

Some failures are held until the stage that found them finishes, and are
written then: `join_values` collisions at a Sink that writes on its own thread,
Aggregate `add_record` failures found on the Aggregate's input thread, and
Combine output-row failures found on the Combine's driver thread. They are
charged to the memory budget and move to the spill directory past 16 MiB, or
sooner when memory is short, where they count toward
`storage.spill.disk_cap_bytes` (E320). A Combine holds its driver rows and
build rows apart, each with that bound. Output-row failures found inside a
grace-hash, sort-merge or IEJoin join stay in memory, uncharged. Records a correlation key
holds until their group is decided are that feature's own state, not DLQ
output.

Under `dlq_granularity: document` three things are held, all charged to the
memory budget:

- Each Sink holds every open document's records in a buffer that spills to
  disk when the budget needs the memory, until the document's verdict is
  final.
- A failed document's failing records are held as their dead-letter rows
  until the document is rejected. They move to one file in the spill
  directory when the budget needs the memory, and count toward
  `storage.spill.disk_cap_bytes` (E320). If one more held row would not fit
  even with every held row on disk, the run fails with E310.
- For each rejected document, a compressed record of the rows already
  written, so a row several Sinks held is written once. It never spills; if
  it would pass the limit once every held row is on disk, the run fails with
  E310.

See [Document-level DLQ](../pipelines/error-handling.md#document-level-dlq)
and, for what each of these costs,
[How DLQ output is written](../pipelines/error-handling.md#how-dlq-output-is-written).

## Sizing guidelines

| Workload | Recommended limit | Notes |
|----------|-------------------|-------|
| Small files (<10 MB) | 128M | Minimal memory pressure |
| Medium files (10–50 MB) | 256M | Covers most ETL jobs |
| Large files or complex aggregations | 512M (default) – 1G | Multiple group-by keys, large cardinality |
| Multiple large group-by keys | 1G+ | High-cardinality distinct values |

**Target workload:** Clinker is optimized for 1–5 input files of up to 100 MB each, processing 10K–2M records per run.

## Aggregation strategy interaction

Memory consumption depends heavily on the aggregation strategy the optimizer selects:

- **Hash aggregation** accumulates state in a hash map. Memory usage is proportional to the number of distinct group-by values. With high-cardinality keys, this can consume significant memory before spill triggers.

- **Streaming aggregation** processes groups in order and emits results as each group completes. Memory usage is minimal (proportional to a single group's state) but requires the input to be sorted by the group-by keys.

- **`strategy: auto`** (the default) lets the optimizer choose based on the declared sort order of the input. If the data arrives sorted by the group-by keys, streaming aggregation is selected automatically.

To influence strategy selection:

```yaml
  - type: aggregate
    name: rollup
    input: sorted_data
    config:
      group_by: [department]
      strategy: streaming    # force streaming (input MUST be sorted)
      cxl: |
        emit total = sum(amount)
```

Only force `streaming` when you are certain the input is sorted by the group-by keys. If the data is not sorted, results will be incorrect. Use `auto` when in doubt.

### Oversized single rows

An aggregate that keeps `min`, `max`, or another value-buffering binding holds each contributing row's raw values until the group finalizes. If a **single input row's** buffered footprint is larger than the entire `memory.limit`, no amount of spilling can hold it — spill would only re-read the same oversized row. The engine surfaces this per-row overflow rather than absorbing it:

- With `error_handling.strategy: fail_fast` (the default), the run fails with `E310`, naming the Aggregate node and saying that one request for its group state needs more than `memory.limit` can hold, so spilling cannot help.
- With `strategy: continue`, the offending record is routed to the dead-letter queue under the `aggregate_finalize` category, and the run proceeds.

This is almost always a sign the budget is set far too low for the record shape — raise `memory.limit` so a typical row fits comfortably.

## Compositions

A composition (a reusable sub-pipeline included via `use:`) does not get its own memory budget — its operators share the parent pipeline's budget and spill to the same temporary directory. A spilled composition input is scanned sequentially, and its materialization stays charged continuously as ownership moves into the body; it is not briefly dropped from the accounting or charged twice. During body-input schema conversion, the old input and new records are both charged for the short interval when both allocations exist. If that materialization would exceed the hard limit, `E310` names the composition call-site directly. If a later budget overrun happens inside the composition, the error names that same call-site (e.g. `enrich_call`) so you can locate it, prefixing the message with `in composition "enrich_call": ...` when the overrun is internal to the body.

## Monitoring memory usage

Use the [metrics system](metrics.md) to track `peak_rss_bytes` across runs:

```bash
clinker run pipeline.yaml --metrics-spool-dir ./metrics/
```

The metrics file includes `peak_rss_bytes`, which shows the maximum resident memory during execution. If this consistently approaches your memory limit, consider increasing the budget or restructuring the pipeline to reduce intermediate state.

## Shared server considerations

On servers running JVM applications, memory is often at a premium. Recommendations:

- Set `--memory-limit` or `memory.limit` explicitly rather than relying on the default. Know your budget.
- Use `--threads` to limit CPU contention alongside memory limits.
- Monitor `peak_rss_bytes` in production metrics to right-size the limit over time.
- Schedule large pipelines during off-peak hours when JVM heap pressure is lower.
