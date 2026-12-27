# Changelog

All notable changes to Clinker are tracked here.

## Unreleased

### Fixed — windows over a composition's recalculated totals

With a `correlation_key`, a window reading a composition's Aggregate or a
Cull after it could reject every row or stop with E314. It now ranks the rows
the composition returns after rejected contributions are taken out. The
window can use fields for grouping and sorting even when the Sink omits them.

A nested composition can now pass on an empty kept or removed Cull output
without stopping the run.

### Fixed — totals by part of a correlation key, and grand totals with one

An Aggregate that groups by only some fields of a `correlation_key` of several
stopped every run, with E314 or an "internal plan mismatch". So did one with no
`group_by` in any pipeline with a `correlation_key`, unless it had
`strategy: hash`. Both now write what a run over only the accepted records
writes.

An Aggregate with no `group_by` and `strategy: hash` wrote no row when a
`correlation_key` was set and no record was left. It now writes its one row, with
`count(*)` = 0, as it does without a key.

### Fixed — a window reads only the rows of its Transform's input

**Breaking:** the output of a pipeline with a window behind a Route branch
changes, and so can that of one with a window directly behind a Source with a
`correlation_key`. `$window.sum(x)` in a Transform reading `split.low` also counted the
rows the Route sent to its other branches, and `row_number()`, `lag()` and
`cumulative_sum()` read another row's place. The run gave no error. Every
`$window` function now covers the rows of the branch the Transform reads, for an
`exclusive` and an `inclusive` Route, also inside a composition
([#1475](https://github.com/rustpunk/clinker/issues/1475)).

A window behind a Cull, on the kept or the removed rows, stopped every run with
an internal error and now works. A window directly behind a Source with a
`correlation_key`, in a pipeline with an Aggregate that groups by other fields,
could give a row another row's `row_number()` or `lag()`; it now finds its own.
`--explain` names the branch a window index is built from, as in
`Root: node(1).low`.

Windows on several branches of an `inclusive` Route, or before a Route and behind
one of its branches, each keep their own rows in memory, where they shared one
set. Such a pipeline can need a higher `memory.limit` and stops with E310 below
it.

### Fixed — a window can read a Reshape or an Envelope

A Transform with an `analytic_window` that read a Reshape or an Envelope stopped
every run with an internal error about `window_index`. It now computes its
window over the rows that step wrote
([#1473](https://github.com/rustpunk/clinker/issues/1473)).

### Fixed — an Aggregate accepts every input order it is planned to stream

An Aggregate whose Source declares a descending `sort_order`, or one that lists
the `group_by` fields in another order, is planned as a streaming Aggregate, and
then failed on input sorted exactly as declared. It now checks its input against
the declared fields, directions and null placement
([#1466](https://github.com/rustpunk/clinker/issues/1466)). It writes its groups
in that order, which the Aggregate page now states. The error for input that
really is out of order names the declared order and the fields and values of the
two rows; it showed encoded key bytes.

### Fixed — `distinct` in a Combine is refused before the run

A `distinct` or `distinct by` statement in a Combine's `cxl:` aborted the
process with exit code 134 at the first match, whichever join strategy ran. The
pipeline is now refused at compile time, by `run` and `--explain`, with a
message that shows the Transform to add after the Combine. This includes a
pipeline that ran because none of its rows got as far as the `distinct`.

### Added — a program running Clinker can follow each step

`PipelineRunParams::step_observer` takes a `StepObserver`. It is told when each
step starts and whether it finished, failed or was stopped, so a step the run
never reached can be told apart from one that handed on no rows. It is also shown
the records each step inside a composition hands on, one Route branch at a time,
with the names of the calls around it. Runs from the command line are unchanged.

### Fixed — a composition hands on its output

An inequality join as the last step of a composition stopped the run once its
rows went to disk. The run now finishes with the same rows as in memory.

A step that is the output of a composition and that another step inside it reads
too stopped every run. Both now get its rows.

A Cull may be the output too, which also stopped every run: `out: keep` hands on
the rows it keeps and `out: keep.gone` the ones it removes, where `gone` is its
`removed_to`.

### Fixed — lost and wrong rows behind an Aggregate with a `correlation_key`

A pipeline whose source declares a `correlation_key` could finish with exit 0
and wrong rows when a Cull or a Reshape followed an Aggregate. The Cull did not
get the columns that only its rules read, so it dropped every group. The Reshape
did not change the rows its `when` names. This happened inside a composition,
behind the call of one, and also without a composition when the Sink left out
the column in question. Both steps now get all the columns. **Check the output
of such pipelines:** earlier runs gave no error.

Other steps behind such an Aggregate stopped with `E314` or found no rows for the
same reason: a Route, a Combine whose `where` reads a column it does not emit
(written in the pipeline too), or a Sink reading the call. They now run. An
Aggregate followed only by Transforms still stops with `E314` when the Sink
leaves out a column that passes through them, in a composition or not; name that
column in the Transform's `cxl`, for example `emit least = least`.

### Changed — rejected rows name the composition call

**Breaking:** for a Transform or Combine inside a composition, `_cxl_dlq_stage`
now starts with the name of the call, as in `transform:enrich.parse`. It was
`transform:parse`, which was the same for every call of the composition.

### Fixed — a workspace can hold thousands of channels

A catalog now holds up to 65,536 entries. The limit was 1,024 over all kinds,
and every channel is an entry, so a workspace with more tenants than that could
not run any pipeline. A run opens the channel files of its own channel and of the
groups, whatever the number of the others.

### Fixed — a composition call writes what its nodes written in the pipeline would write

**Breaking:** a composition node that uses a column its input port does not
declare now fails compilation with the new code `E169`.

A composition's input port receives the caller's rows as they are, but the
compiler used to describe them with only the port's declared columns, in the
port's order. An Aggregate, Cull or Combine inside the composition then read
its columns by the wrong position whenever the port declared fewer columns
than the caller had, or the same columns in another order. A sum came out
empty or summed the wrong column, and a Combine wrote the wrong input's
values, with no error. A Transform-only composition read the right values,
but any call whose port declared fewer columns than the caller had, or the
same columns in another order, stopped with `E314` at the next Sink, whether
a Source or another node fed it.

The composition's nodes now compile against the rows the call actually feeds
each port. A call writes what the same nodes written in the pipeline at the
call site would write. A Sink with `include_unmapped: false` reading a call
now writes only the columns the node behind the composition's first output
port emits, as it does after the same nodes written inline; before, it wrote
every column the call passed on. Some shapes are still not equivalent: a call
carries only the rows of its composition's first output port, so a composition
whose output reads a Route and one with several output ports differ from the
same nodes inline
([#1315](https://github.com/rustpunk/clinker/issues/1315)). Columns the port does not declare pass through the composition in the
caller's position, so a call fed by a Transform that adds a column runs and
writes that column.

The emitted OpenLineage column lineage changes with it: a composition's
column now names the input column it really reads (an Aggregate's `sum(v)`
named `order_id` before), and the columns a composition passes through now
appear with identity lineage, as they do when the same nodes are written in
the pipeline.

The port's `schema:` is now the list of columns the composition may use. A
node that uses any other column of the caller's rows fails with `E169` at
every call whose rows carry that column, naming the call, the node, the port
and the column, and the help prints the line to add under
`_compose.inputs.<port>.schema`. A Reshape `set` or `overrides` entry on such a
column counts as using it. Before, such a node failed with an error that did
not say the port was the reason: `E203` for an expression, `E200` for a
`group_by`, `partition_by` or Reshape target, `E308` for a Combine, or, for log
`fields`, `E314` only once the run started. `W101` now fires only where a
composition writes a column with the name of a caller column its port does
not declare, not for every column a composition adds.

Warnings no longer make nested nullable-port compositions repeat their
contract checks exponentially. Successful checks are reused when producing
the call's artifacts; each call still reports its own warnings with its own
source locations.

**Breaking:** a column a port declares `any` is now seen by the composition's
nodes with the type the call provides. Before, it was untyped inside the
composition, so a node that used it in a way that type does not support
compiled and wrote empty values; now it fails with `E200` at that call, and
the message names the composition and the port. The help prints the node's
line, or a Combine's `where:` entry, with the column converted to the type the
node needs, such as `emit u = v.to_string().upper()`, for a type the provided
values can convert to; the type checker's detail follows the fix, in a port
schema's spelling. A column the port declares
with a concrete type is still checked with that type, and the columns the port
does not declare reach the composition's output with the caller's types.

A composition's nodes are still checked against its port types; what a call
outputs now follows what the caller passed. A column a composition
does not write leaves the call with the type it arrived with, and a column it
writes has the type its nodes give it from the caller's values, as the same
nodes written in the pipeline would. Before, a column the port declared left
the call with the port's declared type whatever the caller passed: an `int`
column read through an `any` port came out untyped (`any`), and the columns
the port did not declare did not reach the calling scope's schema, so a node
after the call could not name them. A node that does not handle
an empty value in a column its port declares `{ nullable: ... }` now fails
with `E200` at every call, naming the node, the composition, the port and the
column, and the help prints the node's line with the empty case handled, such
as `filter (v ?? 0) > 6`: the line whose expression fails, or, for a Route
branch, a Reshape `when:`, a log `condition:` or a Combine `where:`, that YAML
entry rewritten. A Combine `where:` that compares such a column without
handling the empty case was refused with `E303`, which named neither the
composition nor the port; it is now this `E200`. The help prints one fix,
and prints the rewritten line only when the node compiles with it.
The `E102` that followed it, saying the next call reads a node the pipeline
does not bind, is no longer reported. A composition
that passes such a column unchanged to an inner composition whose port needs it
never empty fails with `E102` at every call; the error names the outer port's
`{ nullable: ... }` declaration as the cause and prints that port's line with
the never-empty type.

**Breaking:** `E102` now admits a caller's column only when the port's
declared type admits it: the same type, a type into its `{ nullable: ... }`
form, or anything into `any`. A caller column with no declared type (`any`)
fed into a port column with a concrete type is now refused; before, it was
accepted and arithmetic over its values could silently come out empty.
`E102` now also accepts `int` into `{ nullable: int }`, which it refused
before. Nothing is converted at the port, so `int` is still refused for
`float`. The message names the call, the port, the column and both types in
the pipeline's spelling, and the help gives the one change to make: the
`schema:` line for a column read straight from a Source, or the line that
converts the column (`emit <column> = <column>.to_<type>()`) to write in a
Transform before the call.

A Sink inside a composition is now checked like the same Sink in the
pipeline: a `mapping:` entry reading a column no row carries is `E365`, and one
whose output name collides with a caller column `include_unmapped: true`
writes beside it is `E364`. Before, both checks stood down inside a
composition.

`E378`'s help for a composition Sink that writes only emitted columns now
moves it with its configuration unchanged, with no `mapping:`, and moves
such a Sink even when its `exclude:` removes every column it reads: the
moved Sink writes the same columns at pipeline level.

A node listed before the node it reads is now bound after it, in a pipeline
and in a composition alike. Before, such a node was left unbound: in a
composition it escaped every check and the call wrote no rows while the run
exited 0. A composition node that reads itself or sits on a cycle now fails
with `E107`, and one whose `input:` names nothing in the composition with
`E004`, as the same mistakes do in a pipeline; before, each wrote no rows
with exit 0. A cycle is reported once; the nodes on it are not bound, so no
second `E107` or follower error such as `E304` is reported. The `E107` help
names the node to change, choosing it so that no node is left reading the
composition's output node, and prints its `input:` line naming the first
input port with which every node on the cycle compiles. A cycle through a
Merge, a Combine or a composition call, or one no port can end, gets a
sentence naming the node to change instead.

**Breaking:** a composition node that reads an input port declared
`required: false` now needs every call to bind that port. A call that leaves
it unbound fails with `E104`, naming the call, the node and the port. The
`E104` title no longer says the input is required, since the port is declared
optional. Before, the node was left unbound: it escaped every check and the
call ran with the node writing nothing. A port nothing in the composition
reads may still be left unbound.

**Breaking:** a composition whose output port is an input port declared
`required: false` (`outputs: { out: opt }`) now needs every call to bind that
port, and a call that leaves it unbound fails with `E104`. Before, such a call
compiled and wrote no rows, not even a header, with exit 0. To migrate, bind
the port under the call's `inputs:`.

A help that prints YAML or a line of CXL for the author to paste now prints
it only once the compiler has tried it where it applies: a line of YAML by
binding the call it is for with it (or, for an `input:` line inside a
composition, the nodes it is for), and a rewritten CXL line by compiling that
node with it. There it must clear the error without raising a new one.
Otherwise the help is one sentence saying what to change, with no code, and
no help offers two fixes. The check covers only that call or node, not the
whole pipeline: another call of the same composition, or a node that reads a
column or node the fix changes, can still fail once the fix is pasted, and
the next compile reports it. Checking a pasted fix against the whole pipeline
is left to later work. The `E104` help tries, in order, the nodes feeding the
call's other input ports, the input ports of the composition the call is in
(for a call inside a composition), then every other node of the calling
pipeline or composition in the order they are declared, and prints the
`inputs:` entry naming the first one with which the call compiles; before,
it named the node feeding the call's first bound port even when the port
refused that node's rows, and with no bound port it asked the author to fill
a name in.

`E102` for a port fed by a Route branch now says a composition input port
cannot read a Route or Cull output port yet and prints the Transform that
passes the rows on (#888). A port that names a composition's first output
port (`call.out`) is told that a call's rows are read by the call's name and
gets the `inputs:` entry naming the call; another output port gets no line
to paste (#1315). An `E102` is no longer reported for a port reading a node
whose own upstream failed, or a composition that failed: the earlier error
says why. A port declared `{ nullable: any }` accepts every
caller type, as `any` does, and an always-empty caller column is described as
such rather than as `any`.

To migrate, add each column `E169` names to the port's `schema:`. For an
`E102` on an untyped column, declare its type where the Source declares it,
or convert it before the call.

Closes [#1221](https://github.com/rustpunk/clinker/issues/1221).

### Changed — sorts compare faster, and a hash Aggregate stops recomputing its groups' hashes as it grows

Output is unchanged; only speed and an Aggregate's memory estimate change.

- **Sorts.** A sort now finds each sort field's column once, before it
  compares, instead of looking the field up by name on every comparison. This
  covers a Sink `sort_order`, a Sort, a Source's declared `sort_order`, an
  analytic window's `order_by`, a sort-merge Combine, and Cull and Reshape
  `order_by`. Rows come out in the same order as before, and ties keep their
  arrival order. The group-key encoder of a streaming Aggregate and of an
  Aggregate's spill to disk now reads each group-by column by position. A
  record that arrives behind another schema handle (a Source that builds one
  per file, say) re-binds the encoder to that handle, so the records after it
  read by position too, with the same output. Timed alone, the encoder took
  0.57 to 0.69 of its previous time, and re-binding made it no slower. A
  sort that must spill a row whose columns are not the sort's own now fails,
  in every build, instead of writing that row's values under the wrong names.
- **Hash Aggregates.** An Aggregate that groups with a hash table keeps each
  group's hash, so it no longer recomputes the hash of every group it holds
  each time the table grows. Results are unchanged, and the order of its
  output rows was already unspecified.
- **Memory.** A hash Aggregate now counts its group table's real size
  against `memory.limit`: the table's whole bucket array, the hash it keeps
  for every group included, as the table reports it. After each record it
  checks whether the next group would still fit the Aggregate's share of the
  limit with the heap of every group it holds. When the table is full, the
  next group makes it grow, and while it grows it holds its old array and a
  new one up to twice that size together, so the check counts both; when the
  table has room, it counts the array it holds. The Aggregate spills as soon
  as the next group would not fit. Depending on its shape it therefore
  spills sooner or later than before, usually sooner. At the default 512 MiB
  limit, with hashbrown 0.15.5 on x86_64, one group-by field and two
  aggregates spill after 458,752 groups instead of about 672,000, and
  `count(*)` alone after 917,504. The same one-field shape in a relaxed
  Aggregate that keeps each group's contributions to re-fold `min` or `max`
  spills later, after 727,262, and one field with four aggregates after
  458,752 instead of about 437,000. Cull's check of the state it keeps to
  decide its groups counts the same table size.

### Fixed — a bounded preview of a Transform that reads one Source and feeds one Sink prints its rows

`clinker run pipeline.yaml --dry-run -n N` failed with an internal error
(exit 1, `completed node-buffer scope retained ...`) when a Transform read one
Source and fed one Sink, the shape of the getting-started walkthrough and the
CSV-to-CSV recipe, and wrote nothing. It now prints the first `N` transformed
rows, the same rows a full run writes first for that input. The preview exits
0, or 2 when it dead-letters a row, and still writes no dead-letter file or
configured output. A preview whose Transform fails part way reports the same
error as a full run. Full runs are unchanged.

Closes [#1220](https://github.com/rustpunk/clinker/issues/1220).

### Fixed — a failed or interrupted read never lets a later step finish on part of its input, and the run reports the first failure

This is a breaking change in which error a failed run reports and in what it
leaves behind.

A Source that failed or was cancelled part-way through its input used to end
that input as if it were complete, so a later step could finish on the rows
read so far, an Aggregate writing totals over part of a file, before the run
failed. Every step's input now ends only when the step feeding it says it has
ended: a Source's when its reader has read all of it (or reached the
`--dry-run -n` limit), and a streaming step's when the step feeding it
finished. A read failure or a cancellation ends the input as incomplete, and
nothing finishes on it.

- **Which error you see.** When several steps or Sources fail, the run reports
  the first failure in the order Clinker runs its steps and logs each later
  one as a warning naming its step or Source. A Sink that fails on a row now
  wins over a later failure of the step that sent it that row; before, the
  later failure could be reported instead and the Sink's dropped.
- **A failing later file leaves nothing finished.** When a Source fails on a
  later file, no step finishes on the earlier files' rows, and nothing is
  published. An output that was being written as rows arrived keeps the rows
  it had written, without its closing syntax, in the failed run's retained
  attempt; nothing reaches a configured output path.
- **Cancellation.** A cancelled run stays cancelled (exit 130) when another
  Source fails on input the run never reached; that failure is logged. A
  failure the run had already reached still wins over a cancellation, except a
  Source read the cancellation itself cut off before the server answered,
  which is reported as cancelled. A `--dry-run -n` preview follows the same
  rules as a full run.
- **Logged warnings.** The later failures are logged at `warn` level, on
  standard output or, when standard output carries data, standard error. The
  [CLI reference](docs/user/src/ops/cli-reference.md) lists their forms.

### Changed — aggregates follow one numeric rule: exact decimal totals, a typed error for every failure, and no decimal–float mixing

This is a breaking change. A numeric aggregate now gives the exact value of its
definition over the group, rounded once, or fails the group with an error that
names the rule and the fix; only a group with no non-null value gives null.

- **Decimal totals are exact.** A decimal `sum`, and the sums inside `avg` and
  `weighted_avg`, are the exact total of the group's values, rounded once (half
  to even) only when the total does not fit a decimal at the result's scale.
  Before, each addition rounded as it went, so a total of quotients such as
  `sum(amount / qty)` could change in its last digits with the order rows
  arrived in or the way a spilled aggregation split the group. A total that
  does not fit a decimal at that scale can change in the last digit. The
  result's scale is the
  largest scale among the group's values, zeros and integers included, so the
  sum of `1.00`, `-1.00` and `2` is now `2.00` in every order (it could be
  `2`). A decimal total is out of range only when the whole group's exact total
  is; a group whose running total passed outside the range and came back used
  to fail and now succeeds.
- **`avg` and `weighted_avg` fail instead of writing null.** A decimal total
  or quotient outside the decimal range, a `weighted_avg` row whose
  `value * weight` is out of range, and a `weighted_avg` whose weights total
  exactly zero (in integer, float and decimal groups alike, as `x / 0` is an
  error) now fail the group as `aggregate_finalize` instead of writing null.
  `avg(x)` is `sum(x) / count(x)` and `weighted_avg(v, w)` is
  `sum(v * w) / sum(w)`, with the same digits and scale.
- **A group mixing decimals and floats fails.** `sum` used to return the
  decimal total without the floats, and `avg` and `weighted_avg` wrote null.
  The group now fails with:

  ```text
  decimal and float in one group: a decimal is never added to a float without an explicit conversion; declare the column that holds the floats `type: decimal` in its Source schema, so every value in the group is a decimal
  ```

- **`if`, `match` and `??` over a decimal and a float no longer compile.** They
  used to type as `any` (or, for `??`, as the right side) and pass the mix on.
  They are now an E200:

  ```text
  cannot mix decimal and float without an explicit cast: the branches of this `if` are a decimal (`amount`) and a float (`price`); declare `price` a decimal in its Source schema, `type: decimal` in place of `type: float`, so the branches have one numeric type
  ```

- **The error's message reaches the author.** The `aggregate_finalize`
  dead-letter reason and a run that stops on an aggregate error print the
  error's message with its fix, and name the author's `emit` instead of an
  internal label (`aggregate by_category.total: ...`). A decimal total out of
  range no longer says "integer sum overflow". Each message gives one fix the
  author can paste, and none converts a float to a decimal: a float Source
  column is declared `type: decimal`, which the reader parses exactly, and a
  computed float is matched by converting the decimal side with `.to_float()`.
  The integer `sum` overflow now prints `sum(amount.to_decimal())`, and a
  `weighted_avg` whose weights are all zero prints a Transform that drops them,
  `config: { cxl: "filter qty != 0" }`. A JSON number read into a `decimal`
  column is still parsed through a float first ([#1299](https://github.com/rustpunk/clinker/issues/1299)).
- **A Cull rule's failure names the rule.** An accumulator failure in a
  `drop_group_when` rule says `` a `drop_group_when` rule failed: `` and gives
  the accumulator's message, instead of naming the engine's label for the
  rule.
- **Envelope footers.** An aggregate in an Envelope `footer:` that fails now
  reports that aggregate error, naming the node and `<section>.<field>`,
  instead of an internal error. It still stops the run.
- **For Rust callers of `clinker-record`:** `AccumulatorError` gains
  `DecimalOutOfRange`, `QuotientOutOfRange`, `ProductOverflow`,
  `ZeroTotalWeight` and `MixedDecimalFloat`; the new `ExactDecimalSum` holds a
  decimal total exactly; `SumState` holds its decimals in an `ExactDecimalSum`
  (`decimal_sum`, `decimal_count` and `decimal_overflow` are gone), and
  `WeightedAvgState` holds exact decimal sums, a count of rows whose product
  overflowed and a count of rows mixing a decimal with a float (its decimal
  totals, `decimal_rows` and `decimal_overflow` are gone, and its integer
  totals are private).

### Fixed — float sum, avg and weighted_avg are exact and no longer depend on memory or row order

An Aggregate's float `sum`, `avg` and `weighted_avg` now give the exact total
of the group's values, rounded once to the nearest float (#1289). They used to
round after every addition, so the answer could change in its last digits with
the order rows arrived in or with `memory.limit`, and a group whose rows were
spread over several spill runs could lose integers: when a run held only
integers and the group's floats were in an earlier run, merging the partial
states dropped the integers from the total.

- **One answer at every memory limit and arrival order.** The same group gives
  the same bytes whether the Aggregate holds every group in memory, spills and
  merges partial sums, streams over sorted input or runs as a time window.
  Integers mixed with floats are added exactly, so an integer larger than 2^53
  is no longer rounded before it is added. A NaN in the group makes the total
  NaN, and `+inf` with `-inf` makes it NaN. Decimal totals follow the same rule
  and are covered by the same checks.
- **Results can differ in the last bits from before.** A float group whose
  values cancel or span many magnitudes, such as `1e16`, `1.0` and `-1e16`
  (now `1`), gives the exact total where it used to give the left-to-right
  one. Window functions are unchanged: `$window.sum` and `$window.avg` still add
  in partition order.
- **A relaxed correlation-key Aggregate retracts `avg` and `weighted_avg`
  without holding rows.** They subtract exactly, like `sum`, so only `min` and
  `max` still make the Aggregate hold each group's raw rows until commit. An
  Aggregate of `sum`, `count`, `avg`, `weighted_avg`, `collect` and `any` now
  keeps a small per-row lineage map instead, and a retracted group equals a
  rerun over the surviving rows.
- **A fully retracted `sum` gives null, not 0.** When a retraction removes every
  contribution to a group's `sum`, the group has no value left, as a group with
  no rows has none, so the `sum` is null where it used to be 0.

### Changed — Cull and Reshape order each group like a Sink sort

A Cull or Reshape `order_by` now orders the rows of each group by the same
rule a Sink `sort_order` uses (see
[How values are ordered](docs/user/src/nodes/sink.md#how-values-are-ordered)),
and applies the `null_order` written there, `last` by default for `asc` and
`desc` alike. Output changes where a group's ordering key holds:

- **A null under `desc`, or with `null_order` omitted.** Nulls came first
  under `desc`; they now come last unless the field says
  `null_order: first`.
- **An authored `null_order: first`.** It was accepted and then ignored; it
  now places the nulls.
- **NaN, `-0.0`, and a column mixing integers with floats or decimals.** An
  integer and a float used to compare as equal, and a NaN could stop the
  comparison, so the rows around them came out in no fixed order. They now
  take their place in the value order.

Closes [#1281](https://github.com/rustpunk/clinker/issues/1281).

### Fixed — a relaxed-key commit that recomputes reads its held inputs on every recompute

When an aggregate's `group_by` omits a correlation-key field, the steps below
it run at the commit and run again for every recompute a failure triggers.
Rows they read from elsewhere in the pipeline — the other input of a
Combine fed by a Source, a Route branch, a Cull port or a composition body's
input — were lost after the first pass, so a pipeline that needed a second
recompute stopped with an internal error ("planned input … was
unavailable"). Every recompute now reads those rows again, unchanged and in
arrival order. The same pipelines also stopped with an internal error when
two such aggregates fed one step, or when the held input came from inside a
composition body; both now run.

The held rows now count against `memory.limit` and may spill to disk under
memory pressure, instead of being checked only against the process's
resident memory. A Route or Cull that feeds a deferred step no longer stops
the run with an E310 naming its process memory.

Closes [#1263](https://github.com/rustpunk/clinker/issues/1263).

### Changed — null_order: drop is accepted only on a Sink sort_order

`null_order: drop` excludes records whose key is null, which only a Sink's
`sort_order` is for. On a field that only orders records it is now refused
when the pipeline is planned, with the reason and one fix: delete
`null_order: drop` and add a Transform whose whole `config` is the printed
`config: { cxl: "filter not <field>.is_null()" }` line, before the node, or
after a Source. Node and field names print in double quotes, escaped as in
every other diagnostic:

- **Cull and Reshape `order_by`.** `drop` used to be accepted and silently
  ignored. It is now an E200 error naming the node and the field:

  ```text
  cull "dedupe": `null_order: drop` is not allowed on `order_by` for field "txn_date": `order_by` only orders the rows of a group, placing nulls `first` or `last`, and cannot remove a row. To remove the rows whose "txn_date" is null, delete `null_order: drop` and add a Transform before this node with `config: { cxl: "filter not txn_date.is_null()" }`.
  ```

- **Source `sort_order`.** `drop` was already refused; the error now also
  gives the fix, the printed filter Transform after the Source, and is
  reported as E200 at the Source like the other ordering-only fields (it used
  to be an E003 "node property derivation failed" error with no location).
- **Transform `analytic_window.sort_by`.** `drop` used to silently take
  null-key rows out of the window partition, so the window functions never
  saw them, while the Transform still wrote those rows. It is now an E200
  error at the Transform, and `null_order` there is `first` or `last` only.
  To leave those rows out, filter them in a Transform before the windowed
  one; unlike the old behaviour, that also removes them from its output:

  ```text
  transform "running": `null_order: drop` is not allowed on `analytic_window.sort_by` for field "amount": `sort_by` only orders the rows of a window partition, placing nulls `first` or `last`, and cannot remove a row. To remove the rows whose "amount" is null, delete `null_order: drop` and add a Transform before this node with `config: { cxl: "filter not amount.is_null()" }`.
  ```

  Two windows that differ only in `null_order` now each read partitions in
  their own order; they used to share one index sorted by whichever came
  first.

The filter is printed only for a field CXL can name as it is: one identifier
of ASCII letters, digits and `_`, not starting with a digit and not a CXL
keyword. For any other field, such as `order id`, `filter` or a flattened
`Address.City`, the error prints no CXL, since that text would not parse or,
for a dotted name, would read another value and drop every row. Its one
next step is the `source_name:` line it prints for that column: in the
column's Source schema entry, set `name` to a new identifier and add that
line, then use the new name wherever the pipeline names the column. Planning
again prints the filter on the new name:

```text
source "orders": `null_order: drop` is not allowed on `sort_order` for field "order id": a Source `sort_order` only states the order its records arrive in, placing nulls `first` or `last`, and verifying it cannot discard a record. To remove the rows whose "order id" is null, first give the column a name CXL can write: in its Source schema entry, set `name` to a new identifier and add `source_name: "order id"`, then use the new name wherever the pipeline names this column; planning again prints the filter to add. A CXL name is one identifier of ASCII letters, digits and `_`, not starting with a digit and not a CXL keyword.
```

Cull and Reshape `order_by` also accept a bare field name, as a Sink or
Source `sort_order` does: `order_by: [txn_date]` is
`order_by: [{ field: txn_date }]`.

For Rust callers, `validate_source_sort_policy` returns the validated fields
(`Vec<OrderField>`) instead of `()`, and `PlanNode::Cull` and
`PlanNode::Reshape` carry the validated `order_by: Vec<OrderField>`. The
window index types (`RawIndexRequest`, `IndexSpec`, `find_index_for`) and
`pipeline::sort::{sort_partition, is_sorted}` take `OrderField`s, and
`sort_partition` takes the positions as `&mut [u64]`.

### Fixed — a rejected document's rows are dead-lettered once under `dlq_granularity: document`, and no held row is lost

Under `dlq_granularity: document`, a Sink could write a document's records
before a node on another branch rejected the document, a row that only a
later Sink held was lost from the dead-letter output, and a failed document's
failing rows had to fit in memory.

- Every Sink now runs after every other node, so each document's verdict is
  final before any Sink writes one of its records. `--explain` lists the
  Sinks last, and dead-letter rows that other nodes write come before the
  rows a Sink writes.
- Each source row of a rejected document is dead-lettered once, however many
  Sinks held it, and `dlq_count` counts it once. Rows that only a later Sink
  held are no longer lost. The exception is a record that an Aggregate, a
  Combine or a Reshape failure already dead-lettered: it is written again, as
  a `document_rejected` row, when a Sink on another branch also received it
  and its document is rejected, and `dlq_count` counts that record twice
  ([#1232](https://github.com/rustpunk/clinker/issues/1232)).
- A failed document's failing rows are held, charged to the memory budget,
  until the document is rejected, and move to one file in the spill
  directory when the budget needs the memory. Past
  `storage.spill.disk_cap_bytes` the run fails with E320; it fails with E310
  only when one more row does not fit with every held row already on disk.
- The record of which rows a rejected document has already written is
  charged to the memory budget too. It never spills, so it ends in E310 if
  it would pass the limit once every held row is on disk.
- A row failure inside an Aggregate, a Combine or a Reshape still
  dead-letters only that record and does not reject its document
  ([#1232](https://github.com/rustpunk/clinker/issues/1232)). A Sink on
  another branch that also received that record writes it again as a
  `document_rejected` row when another failure rejects its document, and
  publishes it when none does. The rows a Combine or an Aggregate writes are
  not yet held back by their document's verdict
  ([#1317](https://github.com/rustpunk/clinker/issues/1317)), nor are the
  rows that pass through a Reshape (#1232). See "Not
  covered" under "Document-level DLQ" in the error-handling reference.

### Changed — a Sink inside a composition body no longer compiles under `dlq_granularity: document`

**Breaking change.** A pipeline whose Source declares
`dlq_granularity: document` and whose composition body declares a Sink is
now refused at compile time with E378. The refusal keeps the guarantee that
no Sink writes a rejected document's records for when body Sinks write
([#1242](https://github.com/rustpunk/clinker/issues/1242)); today a body Sink
writes nothing in a run, so moving it to the pipeline is also how its output
gets written.

Where moving the Sink to the pipeline through a new composition output port
runs today, the error's help prints that move ready to paste, including the
Sink's own configuration. For a Sink that reads a Transform and writes only
the columns it emits (`include_unmapped: false` with no `mapping:`), the
printed move writes those columns as a `mapping:`, so the moved Sink writes
the same columns.
Otherwise the help names
`clinker explain --code E378`, which shows how to declare the Sink's work at
pipeline level.

### Fixed — `--explain` reports what a `dlq_granularity: document` run streams

Under `dlq_granularity: document`, `--explain` reported every Sink, and any
stage that would hand its output to a streaming consumer, as
`buffer: streaming`, though the run streams none of them. Every
Sink now reports `buffer: materialized`, since it holds each open document's
records until the document's verdict, and no Transform, Merge, Route,
Aggregate or Combine reports `buffer: streaming`.

### Changed — a Combine's `match: first`, `all` and `collect` follow the build input's arrival order on every join strategy

`match: first` now picks the earliest matching build record in the build
input's arrival order, whichever join strategy the planner picks. The hash
and grace-hash strategies, which run every equality-only Combine, used to
pick the most recently arrived matching record instead, while the range
strategies picked the earliest; adding a range condition every record
satisfies could therefore change which record enriched a driver. The same
order now sets the row order of `match: all` within a driver and the element
order of a `match: collect` array.

- To pick the latest record, deliver the build input sorted descending, for
  example with a descending `sort_order` on the build Source.
- A `correlation_key` on the build Source sorts its rows by the key before
  they reach the Combine, and "first" follows that order.

### Fixed — a Combine `where:` that fails to evaluate is neither a match nor a miss

A Combine residual that fails to evaluate is neither a match nor a miss. Its
pair is dead-lettered and, whatever the join strategy:

- a driver with no matching candidate and at least one failing one no longer
  reaches `on_miss`: `on_miss: error` no longer stops a `continue` run with
  E319 (the run completes with exit code 2), and `null_fields` no longer adds
  a null-filled row beside the failure;
- `match: first` stops at the first candidate, in build arrival order, that
  is not a non-match: a failing one is the driver's only result instead of a
  later candidate being taken, and a failure of a candidate after the chosen
  one is no longer written (the IEJoin strategies wrote it);
- `match: collect` writes no row for a driver with a failing candidate,
  neither a partial array nor an empty one, and a driver past the 10,000
  entry limit still has every failure among its remaining candidates
  written;
- `match: all` still emits the driver's successful pairs.

On range and equi+range joins, a `match: all` driver whose bodies all skip or
fail no longer reaches `on_miss`, matching equality joins. Under `fail_fast`
a failing residual stops the run with its evaluation error, never E319.

`records_ok`, `records_written` and `max_output_rows` no longer count the
null-filled, later-candidate or partial-array rows these drivers used to
write; under `match: first` the dead-letter counts fall by the failures
after each deciding candidate.

A Route branch condition follows the same rule, which it already did: a
failing condition takes no branch and not the default.

On a hash Combine whose driver streams straight in, the failures of a
`match: all` hot key are held until the probe finishes, and they now count
against `pipeline.memory.limit` as they accumulate, so a key whose residual
mostly fails ends in a memory-limit error rather than growing past the limit
unseen.

### Fixed — a `where:` conjunct beside one or two range conjuncts is applied on the IEJoin strategies

A Combine whose `where:` held one or two range conjuncts and a conjunct that
is neither an equality nor a range, such as `a.lo <= b.v and a.x / b.y > 1`,
never applied that conjunct when the planner picked an IEJoin strategy:
every pair within the ranges matched. The conjunct is now evaluated for
every pair, as on the other strategies.

### Changed — a correlation key writes one dead-letter row per failure

A correlation key no longer removes, merges or relabels a failure row. Every
failure writes its own trigger row under a key exactly as it does without
one, triggering field and value included; the key only adds the rows a
failing group condemns. Every `_cxl_dlq_trigger_id` names a trigger row the
run wrote.

- A Combine driver that fails against several build rows is written once per
  failure, each copy followed by the build row of that failure. A build row
  now reports its own Source and row number on every join strategy, and
  under a key it is held with its failing driver's group: it never condemns
  its own group, is not counted a second time against `max_group_buffer`,
  and is not retracted from relaxed Aggregates.
- A row that fails on two inclusive Route branches writes two trigger rows,
  one per branch, including in an overflowing group.
- Every join strategy writes the same rows for the same failing input. The
  hash build-probe strategy used to dead-letter a driver at its first
  failing match and drop the output of its other matches; under
  `match: all` it now evaluates every matched pair like the other
  strategies: each failing pair is one failure, and the driver's successful
  matches are still written. IEJoin and sort-merge failures now name the
  driver's row in their error detail, as the hash strategies do.
- Under a key, `dlq_count`, `records_dlq` and the `dlq.max_rate` numerators
  therefore rise to the counts the same failures give without a key, plus
  the rows the failing groups condemn.
### Changed — memory-limit failures (E310) name what holds memory and a limit that works

**Breaking diagnostic and Rust API change.** An E310 now reports the request
the engine refused, read from one account of the run's charged memory at the
refusal:

```
E310 "totals": needed 2.0 MiB more for group state, but only 704.0 KiB of memory.limit 8.0 MiB was left
  charged 7.3 MiB of 8.0 MiB (91%) · private memory 200.0 MiB
  largest holders:
    "enrich"  join build side  3.5 MiB  cannot spill
    "totals"  group state  1.0 MiB  requester
    "sorted"  rows buffered between "orders" and "sorted"  1.0 MiB  in use
    "orders"  rows read from the source  768.0 KiB  paused source
    "dedupe"  decision state  256.0 KiB  cannot spill
    +2 more holders  192.0 KiB
    not held by any one node  640.0 KiB
  reclaim: none attempted
  fix: raise the limit to at least 10M — the smallest limit with room for this request and what the run already holds; later stages may need more
    pipeline:
      memory: { limit: "10M" }
    or: --memory-limit 10M
  remedy: "enrich"'s join build side holds 3.5 MiB and could not be spilled; see "Join build side" in clinker explain --code E310
  See: clinker explain --code E310
```

- The headline keeps the greppable `E310 "<node>":` prefix, the node's name
  now in double quotes as every node name in the report is, and names what
  the memory was for in pipeline terms and how much of the limit was left. It
  adds `and nothing more could be spilled` only after the engine tried to
  spill; a report whose reclaim line says `none attempted` does not claim
  it. A request larger than the limit on its
  own, or than the limit leaves beside state that cannot spill, says
  `one request ... needs N, more than memory.limit L can hold — spilling
  cannot help`.
- A step that stops because the process's own memory passed the limit,
  rather than the charged total, says so: `E310 "<node>": process memory
  peaked at P resident, over memory.limit L, while "<node>" held <what>; the
  run had charged C`, and its suggested limit is that reading rounded up.
  It never claims the limit is fully held.
- A join, sort-merge or grace fallback that finds the run already over the
  limit while it works now spills other steps' state first and stops only
  when that cannot make room. Its report states what the run held instead
  of a request: `E310 "<node>": the run held H, over memory.limit L, while
  "<node>" held <what>`, adding `and nothing more could be spilled` only
  after a round, and its suggested limit is what the run held,
  rounded up: `fix: raise the limit to at least N — the smallest limit with
  room for what the run already holds; "<node>" and later stages may need
  more`. If the round makes room but the process's own memory is still over
  the limit, the report takes the process-memory form above.
- An in-memory hash join no longer counts its build rows twice near the
  limit once its table holds them. The text inside those rows can still be
  counted twice ([#1394](https://github.com/rustpunk/clinker/issues/1394)).
- Below it: the charged total against the limit, the five largest holders
  and why each still held its memory, what the reclaim round asked and
  freed, the smallest limit that would have granted the request in YAML
  and `--memory-limit` form, and a remedy keyed to the largest holder that
  cannot spill. A Source still reading is listed as `active source`; a
  Source's rows, paused, active or after it has finished reading, never count
  as state that cannot spill, and a Source is never the remedy. Rows read by
  several nodes name each of them: `rows buffered between "split" and "a",
  "b"`. An Aggregate whose `group_by` leaves out a correlation-key field keeps
  its groups in memory for the whole run, and its group state is listed as
  `cannot spill`.
- A Reshape or Cull group too large to hold whole is identified by where its
  first row came from (`group: the one whose first row is row 4812 of source
  "orders"`, the row number the dead-letter output writes in
  `_cxl_dlq_source_row`); a group whose first row was not read from a Source
  gets no `group:` line. The report no longer prints the group's key: it
  names nodes, surfaces and byte counts only, never a record value.
- A join that stops while matching a part of its build side it could not
  split further says about how many distinct join keys that part held
  (`join partition: about N distinct keys`), and, when it is one, that one
  key's rows cannot be split across partitions. The count is an estimate;
  no key is printed.
- A Source, writer or worker whose own allocation the memory limit refuses
  now fails the run with this E310, naming that node, instead of an
  I/O-shaped budget error, including inside a composition body (the message
  is prefixed with the composition's name) and when it is reported together
  with other errors.
- A Combine build key that fails to evaluate now fails with the same error a
  probe key does, not E310.

`clinker explain --code E310` describes each part and has a section per kind
of state; Cull's held group rows (`rows held for Cull groups`) now have their
own section, apart from its per-group decisions (`decision state`).

For Rust callers, `PipelineError::MemoryBudgetExceeded` now carries one
`report: Box<MemoryShortfallReport>` in place of `node`, `used`, `limit`,
`source` and `detail`. `clinker_plan::runtime_error::BudgetCategory` and its
`clinker_plan::BudgetCategory` re-export are removed: match on
`report.requester` (the node and its `MemorySurface`) instead.

### Changed — records group by exact numeric value, and NaN is one group

Every place that puts records into groups now decides whether two values
are the same group by the rule sorting uses (see
[How values are ordered](docs/user/src/nodes/sink.md#how-values-are-ordered)):
Aggregate `group_by`, Cull and Reshape `partition_by`, a window's `group_by`,
correlation keys, `distinct` and output splitting. Output changes where a
group key holds:

- **Integers above 2^53.** Distinct integers are distinct groups however
  large. Integers used to be grouped through a float, so neighbours such as
  `9007199254740992` and `9007199254740993` merged into one group.
- **An integer and a decimal of equal value** are one group, as an integer
  and a float of equal value already were. They used to be two groups.
- **Negative zero.** `-0.0` and `0.0` remain one group.
- **NaN.** Every NaN key, whatever its sign, is one group, separate from the
  null group. A NaN key used to stop the run in Aggregate, Cull, window
  partitions and output splitting; to fail the record in `distinct`, handled
  like any other evaluation error under `error_handling`; and to join the
  null group in Reshape and in correlation keys.
- **The written group value.** A group reports the value of its first-arriving
  row, the same with or without spilling to disk. An integer group-by column is
  now written as integers (JSON `42` where it was `42.0`), and integers above
  2^53 are written exactly where they were rounded. A column that holds both
  integers and floats writes each group as its first row held it.
- **Session-window Aggregates.** A session-window Aggregate grouped by an
  integer column, or by a column holding integers among other numbers,
  writes its groups in a different order than before. The order is the same
  on every run, but it is not the value order: a group keyed `10` can be
  written before one keyed `9`. Session groups are written in key order in a
  later release.

Reshape still puts empty strings and array- or map-valued cells in its null
group, unlike Cull
([#1022](https://github.com/rustpunk/clinker/issues/1022)).

### Fixed — sorting places NaN, negative zero and mixed numbers by one rule

A Sink or Source `sort_order` and a window's `sort_by` now order every value
by one rule, described in
[How values are ordered](docs/user/src/nodes/sink.md#how-values-are-ordered).
Output changes where a sort key holds:

- **NaN.** Every NaN, whatever its sign, is one value that sorts after `inf`
  in ascending order and first in descending order. A NaN used to compare
  equal to every value, which made it a barrier: the records around it could
  be left unsorted, and the output could depend on the memory limit, because a
  sort that spilled to disk split the records at different places.
- **Negative zero.** `-0.0` and `0.0` are equal, so they keep their arrival
  order.
- **Integers, floats and decimals in one column.** They compare by exact
  value: the integer `9007199254740993` sorts after the float
  `9007199254740992.0`, and an integer and a decimal of equal value are equal.
  A sort that spilled to disk used to compare an integer with a float by raw
  bytes of different meaning.
- **Values of different types in one column** order by a fixed rank: booleans,
  numbers, strings, dates, datetimes, arrays, maps. They used to compare equal.
- **Leap seconds.** A leap-second datetime sorts with the instant one second
  later, as a sort that spilled to disk already did.

Nulls are still placed only by `null_order`.

### Fixed — Aggregate min and max no longer depend on arrival order

Aggregate `min` and `max` now compare values by the rule sorting uses
([#1283](https://github.com/rustpunk/clinker/issues/1283); see
[How values are ordered](docs/user/src/nodes/sink.md#how-values-are-ordered)).
They used to skip a value they could not compare with the current minimum or
maximum: in a column holding both integers and floats, a value of one type
that arrived after a value of the other type was ignored, so
`max` of `5, 3.5, 1, 7.5` could answer `5`. A NaN that arrived first stuck as
the minimum, and because a group spilled to disk was folded in a different
order, the answer could change with the memory limit.

- **Numbers** compare by exact value across integer, float and decimal.
- **NaN** is the largest value.
- **Equal values** return a fixed representative: `min` prefers an integer,
  then the decimal with fewer fractional digits, then the float with the
  smaller sign, and `max` the reverse, so `min(1, 1.0)` is `1`,
  `max(1, 1.0)` is `1.0` and `min(-0.0, 0.0)` is `-0.0`.

Nulls are still skipped. The answer is now the same for every arrival order
and every memory limit.

### Changed — terminal Output nodes are now Sinks

**Breaking YAML and Rust API change.** The terminal destination node is now
authored as `type: sink`. The retired `type: output` spelling is rejected with
E376 and a source-located `type: sink` correction; it is not retained as an
alias.

Rust callers must migrate `OutputConfig` to `SinkConfig`, `OutputBody` to
`SinkBody`, `PipelineNode::Output` to `PipelineNode::Sink`, and
`PipelineConfig::output_configs()` to `PipelineConfig::sink_configs()`. The
compiled form is `PlanNode::Sink` with `PlanSinkPayload`.

Only the terminal-node concept changed. Output ports, output fields and
projections, serialized output formats, command output, writer results, and
OpenLineage output datasets keep their established vocabulary.

### Fixed — dry-run now performs the documented compile check

Bare `clinker run --dry-run` now compiles the plan and applies channel/group
overlays before returning, while still stopping before runtime source discovery,
reader and writer setup, or record processing. Compilation may inspect source
metadata or matchers for planning estimates. This restores the behavior the CLI
reference, explain pages, and deployment examples already promised: CXL parsing
and type checking, schema binding, DAG wiring, and plan-time gates all run during
a dry-run.

### Changed — compile failures retain structured diagnostics

**Rust API change.** Plan compile failures now use
`PipelineError::PlanDiagnostics` instead of flattening their code, help text,
severity, and spans into `PipelineError::Compilation`. Channel-overlay failures
use `PipelineError::OverlayDiagnostics` so renderers do not blame the pipeline
file for an overlay error. Downstream exhaustive matches on `PipelineError`
must handle both variants.

`clinker_core_types::Diagnostic::error` and `Diagnostic::warning` now enforce
the compile-time diagnostic registry in debug builds. A code passed to either
public constructor must be registered with the matching severity; an unknown or
mismatched code triggers a debug assertion. Downstream code that constructs
Clinker diagnostics must register its codes before upgrading.

`PlanDiagnostics` also records whether its line-only spans are safe to resolve
against the pipeline document. Untrusted spans remain in the structured value
for consumers that can attribute them; the CLI simply omits the source snippet.
### Changed — an Output's `mapping:` is an ordered sequence, and its direction is fixed

**Breaking change to a hand-written YAML key.** `mapping:` was a map of column
name to column name. It is now a sequence, one item per output column:

```yaml
mapping:
  - order_id                # carried through under its own name
  - sold_to: customer_id    # written as `sold_to`, read from `customer_id`
```

A bare scalar carries a column through unchanged; a single-key pair renames.
Declaration order is the output column order — which the map form could not
express at all. Columns the block does not list are appended after it when
`include_unmapped: true` (the default) and dropped when it is `false`.

**The pair direction is `output_name: source_column` — output on the left.**
That is the direction the user guide always documented and the plan layer
always assumed; the executor's rename pass implemented the reverse, so a block
written to the documentation renamed nothing and the run still exited 0. Both
halves now agree on the documented direction.

Migration, both mechanical:

- Put `- ` in front of each line. A pair whose two sides are the same column
  collapses to a bare name.
- **Swap the two sides of each remaining pair.** The engine looked map entries
  up by the incoming field name, so the key was the *source* column:
  `customer_id: sold_to` renamed `customer_id` to `sold_to`, which is now
  `- sold_to: customer_id`.

A map-valued `mapping:` is rejected at compile time with **E364**, and the
message prints your own block already converted — lifted, collapsed, and with
each pair swapped as above. The one block that swap is wrong for is one written
to follow the *old documentation*, which described the opposite direction: such
a block matched no incoming field and so renamed nothing at all, and the
diagnostic says so. It has no behaviour to preserve — swap those pairs back to
what you originally meant.

`mapping:` is now a column **selection**, not a rename overlay. Four silent
outcomes are therefore compile errors:

- a repeated output name (**E364**);
- an empty block, `mapping: {}` or `mapping: []` (**E364**) — it declares an
  output with no columns; remove the key to write every upstream column;
- an output name that `include_unmapped: true` would also carry through
  (**E364**) — the file would carry the column twice and readers would resolve
  the passthrough copy, losing the renamed value;
- an item naming a column that does not exist at that point in the pipeline
  (**E365**, with the available column list and a `did you mean`).

`exclude:` naming a column the mapping *produces* is deliberately **not** an
error. `exclude:` matches incoming column names, so it removes the upstream
column of that name and leaves the mapped one standing — which is exactly the
fix the collision diagnostic above prescribes.

A `mapping:` item may name an `auto_widen` drift column when the output sets
`include_unmapped: true`, which is what expands the sidecar to top-level
columns; under `include_unmapped: false` the sidecar stays packed and the item
is rejected. Similarity to a declared name does not change that waiver: edit
distance can suggest a spelling only after absence is known, and a real drift
column may happen to be similar. **W365** reports the item after the run if no
written record supplied it. Column names in `mapping:` are matched bare — there
is no qualified `input.column` spelling.

Rust callers must also migrate `OutputConfig.mapping` from
`Option<IndexMap<String, String>>` to `Option<OutputMapping>` (constructed from
`Vec<MappingEntry>`). `OutputSpec.mapping` is now a `Vec<MappingEntry>`, and
`ExecutionReport` struct literals must supply the new `advisories` field.

Run `clinker explain --code E364` or `clinker explain --code E365` for the full
pages.

### Changed — every record writes every column an Output's `mapping:` declares

**Breaking change for streams whose records differ in shape.** When a record
does not carry an item's source column, that column is now written **empty**
rather than omitted. Previously such a record passed through without the column,
so the file's shape depended on the data.

The declared column set is the same for every record, in declaration order. That
follows from what the surface already promises: `mapping:` is the author's
statement of which columns the file carries and in what order, and a column that
vanishes on some rows contradicts both. It also makes the output schema a
function of the config rather than of whichever record happened to arrive first —
which matters, because most write paths derive the file's header from exactly
that first record.

Affected: a multi-record-type source, a composition body's open row, and columns
reaching the sink through the `auto_widen` sidecar. A homogeneous stream, where
every record carries every mapped column, is unchanged.

If a `mapping:` block relied on the old behaviour to produce a
per-record-variable column set, remove the items for the columns that vary and
let `include_unmapped: true` append them instead — that path still follows the
data.

### Added — end-of-run reporting for an Output's `mapping:` block

Two advisory warnings, printed to standard error when a run finishes. Neither
changes the exit code: both describe a file that was written and is readable,
and by the time a stream ends the run's other outputs have already been flushed.

- **W365** — a `mapping:` item whose source column *no record* carried, so the
  item wrote an empty column in every row. This replaces a write-boundary
  **E365** that aborted such runs. The abort tested the wrong thing: it checked
  the established output schema, which on most write paths is derived from the
  first record, so it killed runs whose first record merely happened to be
  sparse while staying silent about a column absent from every record after the
  first. Tracking resolution across the whole stream separates the two cases
  exactly — a misspelling is carried by no record, an ordinary sparse column is
  carried by some record and is not reported.
- **W366** — an upstream column dropped because a `mapping:` output name
  occupies its place in the header. The mapped value still wins, unchanged; what
  is new is that the displaced column is named rather than lost in silence.
  Where the planner can enumerate the columns reaching that output, the same
  collision remains an **E364** at compile time.

Run `clinker explain --code W365` or `clinker explain --code W366` for the full
pages.

### Removed — the `best_effort` error strategy

**Breaking change.** `error_handling.strategy` now accepts exactly `fail_fast`
and `continue`. The third spelling, `best_effort`, is gone.

It never had behaviour of its own. The runtime made one decision per record
failure — propagate it, or dead-letter it and keep going — and `best_effort`
took the same branch as `continue` at every site, so the two produced identical
DLQ entries and identical exit codes. The documentation claimed otherwise (that
`best_effort` continued "without writing error records", and that it was "the
most lenient strategy"), which made the config surface look like it offered a
third disposition that the engine could not deliver.

Replace `strategy: best_effort` with `strategy: continue`. A pipeline still
carrying the old value is rejected at config-validation time with a message
naming the replacement and pointing at the offending line, rather than a bare
unknown-value error.

A genuine partial-success mode — one that actually differs from `continue` —
can be designed on its own merits later; nothing about this removal forecloses
it.

### Changed — three channel-overlay conditions moved to their own diagnostic codes

**Diagnostic code change.** Three conditions raised while resolving a channel or
group overlay shared a code with an unrelated composition-binding check. Because
a failure now prints `See: clinker explain --code <CODE>`, sharing sent readers
of one condition to a page describing the other — for a pipeline that may not
use compositions at all. Each condition now has its own code and its own page:

| Condition | Was | Now |
|---|---|---|
| Channel var declaration changes an existing type, or its default does not match its declared type | `E107` | `E116` |
| Channel var name shadows a reserved `$pipeline.*` / `$source.*` field | `E110` | `E117` |
| `vars.source` block keyed by a source the pipeline does not declare | `E111` | `E118` |

The old codes keep their original meanings — `E107` a cycle in the flat
post-expansion graph, `E110` an extraction selection naming a node absent from
the DAG, `E111` a composition body with zero nodes — and are still emitted for
those. Only the overlay conditions moved.

Tooling that greps run output or CI logs for `E107`, `E110`, or `E111` to detect
an overlay misconfiguration needs to match the new codes instead. Nothing in
pipeline or channel YAML changes.

### Changed — JSON output expands dotted column names into nested objects

**Behaviour change.** A JSON output previously emitted every column name
verbatim, so a column named `customer.name` became the literal key
`"customer.name"`. It now expands into `{"customer": {"name": …}}`, matching
what the XML writer has always done with the same column set — so a pipeline
that reads nested JSON and writes JSON reproduces its input shape. This applies
unconditionally; there is no option to keep the old output, because a per-output
flag would mean the same column name meant different things at different
outputs.

Any pipeline whose output schema carries a dotted column name emits a different
JSON shape than before. This includes columns produced by the JSON and XML
readers' flattening, and — under `include_correlation_keys: true` — the
engine-stamped `$ck.<field>` columns, which now nest under a `"$ck"` object.

- To emit a key that genuinely contains a `.`, escape the separator in the
  column name: a column declared `a\.b` writes the single key `"a.b"`. The full
  grammar, including the reserved `[`, is documented at
  `docs/user/src/cxl/field-paths.md`.
- Two column names that cannot both be expanded — a column `a` holding a value
  alongside a column `a.b` needing `a` to be a container, or two spellings of
  the same path — are now refused before any byte is written, naming both
  columns, on the JSON **and** XML writers. The XML writer previously emitted
  two sibling elements for that column set, which its own reader then rejected
  on the way back in.
- A column name carrying a malformed escape (a `\` not part of `\.`, `\[`, or
  `\\`, as in a column literally named `C:\temp`) is likewise refused, with the
  corrected spelling in the message.

Known gap: the readers still join flattened path segments without escaping them,
so a source key that literally contains a `.` arrives as an unescaped column
name and writes back nested. The read-side inverse is tracked at
<https://github.com/rustpunk/clinker/issues/920>.

### Added — scoped variables and the `state` node

- Three-scope variable system: `pipeline`, `source`, and `record`.
  Each scope has its own lifetime (run / source-file / record),
  reader namespace (`$pipeline.*`, `$source.*`, `$record.*`), and
  runtime registry. See `docs/src/pipeline/variables.md` for the
  full reference.
- New top-level `vars:` block declares each variable's name, scope,
  type, and optional default. Reads typecheck against the declared
  registry; writes are rejected if the variable isn't declared with
  that scope.
- New `state` node — the only construct that can mutate a scoped
  variable. The node is a pass-through for records but evaluates
  per-assignment CXL programs and writes results into the
  scope-keyed runtime registry.
- New `phase: init` mode on the `state` node. Init-phase nodes (and
  their transitive ancestors) run to completion before any
  runtime-phase node sees a record. Use case: pre-load lookup
  tables, derive cutoffs from a config source.
- Qualified post-merge syntax `$source.<input_name>.<key>` for
  reading source-scope variables across a Merge or Combine
  boundary, paired with E172 rejecting the unambiguous bare form.
- Composition body opt-in via `_compose.scoped_vars`. Parent scoped
  variables are sealed from composition bodies by default; bodies
  must declare what they consume in their signature, and types must
  match (E174).
- New diagnostics: E164, E170, E171, E172, E173, E174, E175.
  Each carries primary spans on the offending reference and
  secondary spans pointing at the conflicting writer or parent
  declaration.
- `$record.<key>` writes use a dedicated 64-key channel separate
  from `$meta.*`'s 64-key channel, so heavy `$meta` use can't
  starve `$record` writes (and vice versa).
