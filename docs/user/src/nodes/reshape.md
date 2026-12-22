# Reshape Nodes

Reshape nodes observe a whole correlation group and, per group, **mutate** the rows whose state caused a rule to fire while **synthesizing** new rows derived from those trigger rows. They are the node for "look at everything an entity did, then fix one record and insert the record that should have been there" — work no other node can do:

- **Aggregate** reduces a group to one summary row.
- **Transform** emits 0 or 1 record per input record.
- **Combine** joins records across sources.

None of those produce new records derived from a group's observed state while preserving the originals. Reshape does.

Reshape is a **blocking grouping operator**: it buffers every record of a group before any output row leaves, because a rule cannot decide what to synthesize until it has seen the whole group. It has a single output.

## Basic structure

```yaml
- type: reshape
  name: backfill_plans
  input: plans
  config:
    partition_by: [employee_id]
    order_by:
      - { field: plan_start, order: asc }
    rules:
      - name: fix_long_plan_years
        when: "plan_start - plan_end > 365"
        mutate:
          set:
            plan_end: "plan_start"
        synthesize:
          copy_from: trigger
          overrides:
            status: "'synthesized'"
```

For each `employee_id` group, every row where `plan_start - plan_end > 365` (the trigger) has its `plan_end` rewritten and a new row synthesized from it with `status` overridden to `synthesized`.

## `partition_by`

A list of field names. Records sharing the same values for all `partition_by` fields form one group, and every rule observes and acts within a single group. This is the correlation key the operator reasons over.

### Whole-input grouping (`partition_by: []`)

An empty list is the degenerate case of that key: every record shares it, so the entire input forms **one** group and the rules apply across the whole dataset rather than per entity.

```yaml
- type: reshape
  name: relabel
  input: rows
  config:
    partition_by: []          # one group: the whole input
    order_by:
      - { field: amount, order: asc }
    rules:
      - name: flag_large
        when: "amount > 100"
        mutate:
          set:
            label: "'large'"
```

`order_by` then sorts the whole input as a unit, and the [no-cascade contract](#no-cascade) applies across every record at once. Two consequences follow from there being only one group:

- The **whole input** must fit `memory.limit` at finalize, since a single group has to be resident when its rules fire (see [Limits](#limits)). Whole-input grouping is for datasets that fit the budget, not for bulk row-at-a-time work — a per-record mutation with no cross-record dependency belongs in a [Transform](transform.md), which streams.
- A [mutation conflict](#mutation-conflicts) rolls back the whole group, so one conflict rolls back the entire run's records rather than one entity's.

### Values Reshape cannot key

Reshape groups a record under a single **null group** whenever it cannot build a key from the partition value. Today that covers all of:

- the column being absent from the record
- an explicit null
- an **empty string** (`""`)
- an array- or map-valued cell (a multi-value column)

A `NaN` float, of either sign, is one group of its own, not part of the null group. Numbers group by exact value, as in [Aggregate](aggregate.md#group-by-fields): `1`, `1.0` and the decimal `1` are one group, and distinct integers never merge, however large.

So `account=""` and `account=null` land in the *same* Reshape group. Note that [Cull](cull.md#values-cull-cannot-key) does **not** fold empty strings — there, `account=""` and `account=null` are two groups. The difference is unintentional and tracked in [#1022](https://github.com/rustpunk/clinker/issues/1022); until it is resolved, do not assume one node's grouping matches the other's for blank values.

If a blank-heavy column is your partition key, expect one large null group. Normalize blanks upstream (a Transform that maps `""` to a real sentinel) when you want them grouped separately.

## `order_by`

Optional. A list of sort fields applied within each group before rules run, so order-dependent synthesis is deterministic. Arrival order breaks ties.

Each entry is either a field name, which sorts ascending, or a map `{ field, order, null_order }`:

| Key | Values | Default |
|-----|--------|---------|
| `field` | a column of the input | required |
| `order` | `asc` or `desc` | `asc` |
| `null_order` | `first` or `last` | `last` |

```yaml
order_by:
  - plan_start                                  # same as { field: plan_start }
  - { field: plan_end, order: desc, null_order: first }
```

Each group is ordered this way before its rules run, exactly as a Sink `sort_order` orders rows (see [How values are ordered](sink.md#how-values-are-ordered)): a null goes where `null_order` puts it, `last` by default for `asc` and `desc` alike; numbers compare by their exact value across integers, floats and decimals; every `NaN` is one value after every number, and so comes first under `desc`; `-0.0` equals `0.0`; and rows the order calls equal keep their arrival order.

`null_order: drop` is rejected when the pipeline is planned. `order_by` only arranges the rows of a group; it never removes any. To leave out rows whose field is null, filter them in a Transform before the Reshape:

```yaml
- type: transform
  name: started_only
  input: plans
  config:
    cxl: |
      filter not plan_start.is_null()
```

## Rules

Each entry in `rules:` is a declarative rule with a name, a trigger predicate, and optional mutation and synthesis actions. Rules are evaluated in declaration order — but every rule observes the **same original group snapshot** (see [No cascade](#no-cascade) below).

### `when` — the trigger predicate

`when` is a CXL boolean expression evaluated against each row in the group. A row for which `when` is true is a **trigger row** for that rule: its `mutate` rewrites it, and its `synthesize` derives new rows from it. CXL boolean operators are `and` / `or` / `not` (Clinker's expression language is not SQL).

### `mutate` — in-place trigger-row mutation

```yaml
mutate:
  set:
    plan_end: "plan_start"
    note: "concat(note, ' (corrected)')"
```

Each `set:` entry is `field: <CXL expression>`. The expression evaluates against the original trigger row and overwrites that field's value on the row.

Two restrictions are enforced at compile time:

- A `set:` target must already exist in the upstream schema. Reshape mutates existing columns; it does not add new ones. Emit the column from an upstream Transform first if you need it.
- A `set:` may not write a `partition_by` field — group identity must survive Reshape.

### `synthesize` — deriving new rows

```yaml
synthesize:
  copy_from: trigger
  overrides:
    plan_date: "'2024-01-01'"
    status: "'synthesized'"
```

For each trigger row, `synthesize` emits one new row:

- `copy_from: trigger` — the new row starts as a copy of the trigger row's values, then `overrides` are applied on top.
- `copy_from: none` — the new row's columns start null; `overrides` must supply every column (enforced at compile time, so a synthesized row is never silently empty). Inside a composition, a column the caller's rows carry but the input port does not declare cannot be named, so it cannot be overridden: it stays empty on the synthesized row.

Each `overrides:` entry is `field: <CXL expression>`, evaluated against the trigger row. In both copy modes, each target must identify one existing upstream column. To introduce a new column, emit it in a Transform before Reshape.

Whichever `copy_from` a rule uses, a synthesized row keeps its trigger row's [`$source.*`](../cxl/system-variables.md) identity — `$source.name`, `$source.file`, and `$source.event_time`. Downstream, `$source.name` on a synthesized row names the Source its trigger came from, and if a later stage dead-letters the row, the entry is attributed to that Source: it counts toward that Source's `per_source` rate limit and is written to that Source's `per_source` dead-letter file when one is configured. See [Error Handling & DLQ](../pipelines/error-handling.md).

## No cascade

**Every rule observes the original group state.** A row mutated by rule A is not re-observed by rule B, and rule B's `when` predicate sees the row's original values, not rule A's edits. This is a deliberate guarantee:

- **Determinism** — cascade would make rule order silently change output.
- **Single observation** — the group is observed once.

To sequence dependent transformations, chain two Reshape nodes in the DAG so the second observes the first's output.

## Mutation conflicts

If two rules write the **same field** on the **same row**, that is a mutation conflict. Some conflicts are caught at compile time when the rules' selectors statically overlap; content-dependent collisions that cannot be proven at compile time are caught at runtime.

A runtime conflict routes a dead-letter-queue entry under the `mutation_conflict` category, and the **whole correlation group rolls back** — none of that group's mutated or synthesized rows reach the output. The DLQ entry's stage label is `reshape:<node>:<rule_a>+<rule_b>`, naming the colliding rule pair. See [Error Handling & DLQ](../pipelines/error-handling.md).

> **Known issue:** today only the row where the conflict happened gets a DLQ
> entry. The group's other rows are dropped without one, so they appear in
> neither the output nor the DLQ ([#1349](https://github.com/rustpunk/clinker/issues/1349)).

## Audit stamps

Reshape stamps three engine-written columns on its output records so the provenance of a synthesized or mutated row is queryable downstream:

| Column | Meaning |
|--------|---------|
| `$meta.synthetic` | `true` on a synthesized row, `false` on an original (including a mutated trigger row) |
| `$meta.synthesized_by` | the `<node>:<rule>` that synthesized the row (empty on originals) |
| `$meta.mutated_by` | comma-separated `<node>:<rule>` labels of every rule that mutated the row (empty if none) |

Like the `$ck.*` correlation columns, these `$meta.*` columns stay out of the default writer output — they are available for downstream CXL and audit, not silently dumped into your output files.

## Memory model

Reshape is a **blocking, grouped** operator: it groups every input record by `partition_by` before any rule fires, because each rule must observe its whole correlation group (the [no-cascade contract](#no-cascade) forbids folding a group incrementally). It therefore cannot stream — the full group set materializes before the first output row leaves.

That per-group buffer is governed by the same central memory arbitrator every other blocking operator polls (see [Memory & Spill](../ops/memory.md)). As records are grouped, Reshape tracks the live in-memory footprint and, whenever the run crosses the **soft** spill threshold (80% of `memory.limit` by default), it spills buffered groups to disk:

- **What spills:** the **raw input records**, never the post-processed output rows. On reload at finalize, mutation and synthesis re-run in memory exactly as they would have without spilling, so the output is identical whether a group stayed resident or round-tripped through disk — including its within-group row order, which is restored to arrival order after a reload. (Two caveats apply; see *Limits* below.) Spilling input records (rather than output rows) is also what keeps a `copy_from: none` synthesized row — built against the wider output schema — from being reconstructed against the wrong schema; input records all share one uniform schema.
- **Spill priority:** `15`, between grace-hash Combine (`10`) and external sort (`20`). A grouped record buffer costs more to evict than grace partitions (reload pays the re-synthesis CPU) but less than an external-sort merge. Reshape **cannot back-pressure** — once its predecessor has drained there is no upstream channel to pause — so under memory pressure it always spills its own buffer in-thread rather than pausing a producer.
- **Largest-first, stop at the threshold:** when the budget trips, Reshape evicts the largest resident groups first and stops as soon as the resident footprint drops back under the soft threshold — it does not drain every group. The cross-group resident peak is bounded near the soft limit.
- **Skew (one giant group):** a single correlation group whose resident tail alone exceeds the budget is spilled **incrementally** — sliced by the upper bits of each record's admission sequence so successive spill waves evict fractions of the one group — while smaller groups stay resident. The *ingest-time* resident peak therefore stays bounded even under one giant skewed group.

Reshape's buffer is **byte-budget-only**: it does not honor the `error_handling.max_group_buffer` record-count cap. That cap bounds the [correlation-commit](../pipelines/correlation-keys.md) group buffer used by the retraction machinery, a different buffer; Reshape's footprint is bounded by `memory.limit` and the spill path, not by a per-group record count.

The on-disk spill volume Reshape produces is surfaced per stage in `clinker run --explain` (the **Estimated spill volume** and **Spill compression** sections) and, after a run, in the actual per-stage spill totals.

### Limits

Two current limitations qualify the "identical whether spilled or resident" guarantee above:

- **A single correlation group must fit the memory budget at finalize.** The no-cascade contract requires the *whole* group to be resident when its rules fire, so even though cross-group and ingest-time peaks spill to disk, the finalize reload of one group needs that group to fit. Skew slicing bounds the ingest peak, but a single correlation group larger than `memory.limit` has no in-budget representation. Rather than risk an out-of-memory crash, the run **fails loud** with `E310`. The report names the Reshape node and says that one request for the rows it holds for its groups needs more than `memory.limit` can hold, so spilling cannot help. It names the group by the Source and row number of its first row — the row number the dead-letter output writes in `_cxl_dlq_source_row` — and prints byte counts and node names only, never the group's key value:

  ```
  E310 "backfill": one request for rows held for Reshape groups needs 125.0 KiB, more than memory.limit 8.0 KiB can hold — spilling cannot help
    group: the one whose first row is row 1 of source "plans"
    ...
    fix: raise the limit to at least 1M — the smallest limit with room for this request and what the run already holds; later stages may need more
      pipeline:
        memory: { limit: "1M" }
      or: --memory-limit 1M
  ```

  **Raising `memory.limit` is the only fix that leaves your output unchanged.** Raise it to at least the limit on the report's `fix:` line — finalize also holds the run's remaining groups, so that figure is a floor, not a target.

  The other two levers both change what you get, and are worth knowing only so you can weigh them deliberately:

  - *Dropping columns this node does not read*, in an upstream Transform, shrinks each buffered record. But Reshape's output row is the upstream columns plus its `$meta.*` audit columns — it never drops a column itself — so anything you strip upstream is also missing from the written output.
  - *Narrowing `partition_by`* shrinks the group too, but that key **defines** the group the rules evaluate against, so a narrower key changes which records each rule sees and therefore changes your results. Treat the grouping key as a modelling decision, never as a memory knob.

  (A future two-pass finalize could lift this limit.)

  Run `clinker explain --code E310` for remediation keyed to the state that fills the limit.
- **Reshape rules cannot reference `$doc` document context.** Because the spill round-trip does not yet preserve [document envelope context](../pipelines/envelope-and-doc-context.md), a `$doc.*` reference in a rule's `when`, `mutate.set`, or `synthesize` expression would resolve to the real envelope for a resident group but to null for a spilled one — output that depends on the memory budget. A pipeline whose Reshape rules reference `$doc` is **rejected at compile time**. Move the `$doc` lookup into an upstream Transform that copies the value into a record column, then reference that column in the Reshape rule.
