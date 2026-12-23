# Preview breakpoints and replay

**Accepted design.** Enable the optional `debugger` Cargo feature on `clinker-plan` for selector discovery, local replay requirements and finite preview selection. The same opt-in on `clinker-exec` exposes bounded admission and enables the planner and record features. The record feature exposes borrowed scoped variables for private event encoding. The CLI integration test combines lineage with the planner feature for isolation checks. The lineage crate stays featureless. These features do not activate network transports. The default library builds omit debugger APIs. The executor supports finite virtual capture and verification of an unchanged baseline. Edits on supported row-local paths can run locally. Rust hosts can use the synchronous preview API described below.

### Current artifact compatibility

The executor accepts display v1, private ingress v2 and observation v3 with binary frame v3. The three checksums cover separate domains. Verify against a trusted seal and the current engine version. Recompute the ordered frame digest during private readback. Unknown versions, prior layouts missing required evidence and mismatched checksums require recapture. There is no implicit upgrade. Only executor-issued retained evidence can verify a baseline.

A direct multi-input display batch visits supplied snapshots in terminal order. It makes no claim about production merge order. Record replay accepts one authorized unframed virtual source. Finite batch replay binds every required virtual input before execution. The synchronous path uses the production row evaluators without starting ingestion workers or activating configured sources, sinks or dead-letter delivery. It can still use the private spill directory supplied by the host.

## What stops at a breakpoint

A breakpoint selects an authored boundary on a particular compiled pipeline. A preview cut is a finite plan derived by the planner from that pipeline. Before a node, run the transitive dependencies of every required ingress and capture each input before dispatching the target. After a node, include the target and collect each selected output, including empty branches, drops and rejections. Account for every other outcome even when hidden. Exclude unrelated branches and downstream consumers. Preserve planner-inserted dependencies required for correctness. Refuse the request if a required dependency cannot run under preview policy.

The planner owns an immutable cut containing a compiled plan, boundaries, activation inventory, capabilities and resource limits. Extend RunPolicy and PreviewPolicy to dispatch this artifact through the existing executor. A paused session holds a committed capture. Join workers and release channels, source handles, transactions and run-owned spill leases before returning. Resume derives a new cut against the same admitted input snapshot. Reject a changed snapshot or offer an explicit new run.

### Selecting the current preview subset

Call `CompiledPlan::preview_cut` with a checked observation, effective variables, target, phase, sample or record policy, nonzero limits and explicit virtual input grants. The resulting read-only selection borrows the original compiled operators. The default policy admits no inputs. A virtual step identifies a source in the sealed activation inventory. Only the host may supply its immutable records. Selection performs no I/O.

Before dispatch, every data arm has an ordered terminal, even when the user focuses one port. After dispatch, all output ports remain observable alongside drops and rejections. Visibility controls display only. Single-record capture requests require a locally eligible target. The selection cannot certify that the eventual capture is complete.

Walk only proven single-input operators back to virtual sources. A nested selection can follow synthetic input ports out through enclosing calls. An upstream composition that would itself need to run is unsupported, as are stateful dependencies and external sources. The planner checks the entire effective observation before selecting any steps. An edit requires a new compilation, observation and selection.

For two independently admitted record requests, call `Cut::compare_record_plan`. The upstream fingerprint includes ordered ingress arms, schemas, compiled port order, retained ancestors and effective variables. The target fingerprint covers the selected operator and its ordered contracts. A downstream sink rename can leave both unchanged. An eligible target change with stable inputs returns `EditedTarget`. Changed upstream semantics, phase, selector or display-only evidence require recapture. For eligible nested record outputs, the planner binds the invocation chain, enclosing signatures and retained upstream operators separately from the selected operator. Changing only the selected expression can preserve compatible inputs. Missing identity material fails closed. Global settings and module identities remain conservative. Physical paths are excluded. The host must still verify immutable snapshots, versions, actual event completeness, authorization and baseline equality before replay.

With the executor feature enabled, pass the cut to `RunPolicy::admit_debug_cut`. Only a bounded `RecordsPerSource` preview can enter. Charge each virtual read attempt before dispatch and each retained encoded event before allocating. The first failed charge prevents further reads or retention. Reaching a limit does not prove end of input. These counters enforce logical ceilings only. The private store below accounts for retained frames. Direct Route and Transform execution is described below. General dispatch and replay remain open.

## Identity and compatibility

Use the escaped call segments and authored node segment of planner provenance. Keep the port direction and exact name separate. Resolve against the current compilation, with a typed failure for absent, ambiguous, synthetic or incompatible targets. Match repeated calls by the entire invocation chain. Dense IDs are local to one compilation.

Bind each capture to the plan's semantic fingerprint with effective runtime variables, immutable inputs, admitted resources, channel, compiler version and execution settings. Compute upstream and target fingerprints with the same canonical semantic machinery over the corresponding scoped artifacts. Include ordered input arms, schema, punctuation, program and port contracts. Re-resolve after every edit. An unrelated edit permits reuse only after the upstream closure and ingress contract match. A changed target requires a new replay capability check. Incompatible upstream, scope or input changes require recapture.

### Rust host integration

Enable `debugger` on `clinker-exec` and import `clinker_exec::preview`. The module rustdoc contains a runnable end-to-end example. This is a trusted in-process API. There is no network transport.

1. Compare `CAPABILITIES` and pass the host’s required `Versions` to `Preview::negotiate`. Protocol 1 requires display page 1, private capsule 3 and frame 3. Every component must match. Recompile and recapture after an incompatible change. Supply a private directory, finite `Budget` and a revocation token. Reserve an artifact quota for every live handle plus temporary comparison storage. Apply deadlines and process memory limits at the host.
2. Admit YAML and workspace resources inside an isolated compiler worker. Parsing can read environment variables. Compilation can consult paths and compositions. Use `Preview::compile` with the admitted configuration, explicit context and effective variables. Keep diagnostics private until sanitized. Discover authored addresses and ports with `Program::boundaries`. Local eligibility alone cannot authorize an entire path.
3. Resolve source, target and phase with `Preview::select`. Use `Selection::empty_row` to obtain the source layout. Validate every supplied field and the immutable source revision. Report interrupted or failed reads explicitly. Construct `Access` from authenticated host state and pass a fresh cancellation signal, including when retrying. Interrupt a running operation with `Cancel::request` on its clone. Revoke the session separately on loss of access.
4. Call `capture` for a complete finite observation. A successful call returns a private `Capsule`. Pass current grants to `inspect`. Check `Page::restricted` for masked data and `Page::end` for truncation. A limited page leaves the private evidence intact. Use `summary` only for an authorized whole-capture accounting view. No progress callback participates in execution.
5. Call `verify` for an unchanged baseline. For an edit, compile and select again in the same negotiated session and call `replay` on the original selection. Inspect the separate result through the edited selection. Each run receives a fresh memory arbitrator and spill quota. Sweep idle handles, release individual captures and drop the session’s remaining handles on shutdown. Keep raw diagnostics, revisions, records, manifests and scope identifiers out of telemetry, OpenLineage and public responses.

### Discover a finite batch

Use `CAPABILITIES` for the original record workflow. Check `BATCH_CAPABILITIES` separately for finite batches. A build can offer binary hash joins while a specific join still depends on a clock and cannot run. Neither list grants access to data.

For setup on an existing compilation, `CompiledPlan::debug_batch_setup` returns the ordered root sources and whether a complete partition is required. It checks the selected call chain and the locality of every contributing join expression. It cannot validate the supplied records. In the negotiated session use `Preview::multi_inputs` for ordinary batches or `Preview::partition_inputs` for eligible top-level grouped paths. Require every class returned by `MultiSelection::required_capabilities` and check optional operations separately. For example, a pause with input inspection needs `RetainedIngress`, and an edited batch additionally needs `Replay`. Refuse an unavailable operation. Recheck the selection after every edit.

Authorize every source, revision and visible field before binding. The complete set, EOF, memory and spill budgets, cancellation and lease still apply. A scoped invocation can have several aliases for the same root input. Never infer arm order from the deduplicated source list.

## Which operations can replay

The initial exact scope is one independent input event with complete context. Admit only a deterministic row-local Transform or Route whose compiled programs and all referenced functions prove independence, stable inputs and absence of effects. Check every branch predicate, default, output expression and error path. A streaming requirement or stateless scheduling class alone is insufficient. Reject state, ordering dependencies, unknown functions, unbound resources, clock or random reads, external effects and unaccounted logging. Virtual finite input readers must be explicitly granted. Deny all other effects, including output publication, DLQ delivery and unknown capabilities, before opening resources.

Each row below gives the minimum complete transcript for future support. All scopes require exact ordered records, punctuation, schema, source identities, document context, correlation and retraction information where present, and explicit end of scope. A sample is always display only. Refuse replay with the missing capability, arm or scope when proof is absent.

| Compiled behavior | Required evidence | Initial replay |
| --- | --- | --- |
| Independent Transform | One complete record, frozen variables, deterministic functions and all emitted or rejected outcomes | Exact if admitted |
| Route | One complete record, ordered predicates, branch and default identities, all routing outcomes | Exact if admitted |
| Windowed, distinct or stateful Transform | Complete ordered partitions and lookup inputs, or full input for global state | Unsupported |
| Aggregation | All contributors, group closure and ordering, full input for global reductions | Unsupported |
| Sort | Entire sort domain, tie ordering and termination | Unsupported |
| Reshape | Complete ordered partition, triggers, mutations, children and audit metadata | Unsupported |
| Cull | Complete partition with group closure and both retained and removed outcomes | Unsupported |
| Merge | Every arm, observed interleaving and closure of every arm | Unsupported |
| Combine | All build and probe arms, complete lookup domain, duplicate ordering and unmatched outcomes | Unsupported |
| Composition | All required scoped ports, nested call bindings and transitive capabilities | Unsupported |
| Envelope | Complete document with header, body, trailer and framing | Unsupported |
| CorrelationCommit | Complete key scope with commit or rollback and dependent events | Internal only |
| Source | Entire immutable virtual input including decoding and file boundaries | Virtual ingress only |
| Sink | All input, framing, projections and an isolated destination | Unsupported |

### Reading the planner descriptor

With the debugger feature enabled, inspect `Boundary::replay` before offering a replay action. `ExactRecord` describes the smallest sufficient scope for a compiled operator. The host still has to prove that one complete record, all context and every outcome fit within the session limits. Even a filtered record needs an explicit terminal outcome. Route considers predicates in compiled order regardless of the visible port. Exclusive routing stops at the first match or failure. Eligible local receivers support zero-argument `trim`, `upper`, `lower` and `length`. A typed scalar may also use `to_string()`. For `pad_left`, the width must be a nonnegative integer literal within CXL’s string output limit. Omit the fill or use one ASCII character. The planner checks the receiver and all arguments and rejects module bindings. Unknown functions, runtime metadata, clock reads, declarations, validation, logging and extra dependencies prevent admission.

`PreviewOnly(VirtualInput)` identifies a file source without a logical resource binding. It requires a host-supplied immutable snapshot. The descriptor grants no file access. REST and resource-backed inputs report `Unsupported(ExternalRead)`. For unsupported behavior or preview-only boundaries, show the first typed requirement and its `hint()`. Recheck the entire cut after any change.

Apply the following limits in addition to the common session quotas. Until a scope is admitted, allocate no capture storage for it.

| Scope | Accounting and privacy |
| --- | --- |
| Record and Route | Charge one complete event plus every fan-out copy, rejected outcome and metadata. Redact each displayed port and keep frozen variables private. |
| Group, partition, document and full input | Require bounded managed spill for the entire ordered transcript, including framing, triggers and end markers. Protect grouping keys, headers and audit data like row values. |
| Multiple arms and nested calls | Share one quota across all arms and scopes, including interleaving and bindings. Apply authorization and redaction separately to each exposed port. |
| Virtual input and isolated output | Count snapshot, decode and framing bytes. Hide paths and credentials. Never open an external provider or publish output based on discovery alone. |

### Reshape trigger evidence

The internal Reshape evaluator can carry an optional input event sequence alongside the source identity in debugger builds. Stable ordering moves that pair with the record. Originals and every synthesized child inherit the initiating input event. Each output still needs its own sequence when encoded. Equal source ordinals, matching values and rule labels cannot establish a missing link. A mutation conflict discards the entire pending group.

The private frame test verifies the three typed audit stamps before projection. Ordinary display grants continue to exclude engine metadata. Only the complete partition API below accepts grouped execution.

### Projecting one display row

`Admission::project_sample` takes a terminal ordinal, a record supplied by the caller, field grants and a private scratch buffer. The host must bind the record and grants to the current authorized user, workspace, cut and terminal. The projector performs no authentication, input discovery or execution. It cannot establish that a record was observed during a run.

Only visible terminals can be projected. The returned version 1 JSON slice contains the terminal ordinal and cells in compiled field order. The caller must keep the scratch buffer private and expose only the returned slice. An empty grant list leaves every value redacted. A grant applies to one terminal and one exact field name. Engine metadata, undeclared columns, scoped variables and envelope context are excluded. A grant on a container leaves the value omitted. Missing fields differ from nulls. Numeric values use strings with an explicit kind to preserve browser precision.

Each successful projection consumes one retained row and the complete JSON byte length. A short scratch buffer clears the attempted prefix and permits a retry. Exhausting the admission budget stops further projection. Display rows never establish snapshot coverage, EOF or replay eligibility.

### Reporting virtual input completion

Every `Snapshot` carries the host’s terminal read result in `completion`. Supply `Ok(())` only after confirming end of input. Use `Err(ReadFailure::Source)` for a read or decoding failure and `Err(ReadFailure::Incomplete)` for a prefix collected without confirming EOF. Keep these errors free of paths and record data. An empty slice requires the same declaration.

The engine charges the attempt to read past the last supplied row. If it encounters a failure there, it discards the entire capture, including previously sampled arms and spilled data. A display request stopped by its own limit first reports that limit and makes no claim about later reads. A snapshot without confirmed EOF cannot verify a retained baseline even when every supplied byte matches. The host owns the original read and must report its result accurately.

### Sampling direct virtual inputs

With the executor debugger feature enabled, `RunPolicy::sample_virtual_inputs` produces a display batch from host-owned immutable records. It accepts a sample cut where every visible terminal corresponds to its own virtual source, in terminal order. A source after selection and the direct inputs before a Merge are examples. It refuses missing or reordered sources, hidden terminals, record replay requests and any cut requiring operator dispatch. The host is responsible for authenticating the snapshots and revisions, authorizing grants and controlling retention.

A version 1 batch contains a private borrowed slice of complete newline-delimited JSON rows, a manifest and an integrity checksum. It reads one input at a time in terminal order. This display order makes no claim about production interleaving. The manifest binds plan, input and target fingerprints, selection and phase, admitted limits, ordered snapshot revisions and row coverage. Verify it against a trusted checksum before serving stored bytes. The checksum covers both the manifest and the exact framed payload. It does not authenticate callers.

Each read attempt is charged, including the attempt that observes the end of each supplied snapshot. Only `SnapshotsExhausted` establishes an observed end for all supplied inputs. Reaching any limit, even on the last row, leaves coverage partial. The exhausted count describes the leading inputs that returned end of input. A row that failed to fit counts as observed and is absent from retained rows. A cancelled operation returns no batch. Expose only the returned slice. The host owns both the snapshots and scratch space. This projection holds no growing row collection, opens no files and establishes no replay evidence.

### Private event frames

The executor's `debugger::transcript` module encodes one unredacted event into caller-provided scratch space. The host must admit the storage before use, keep it private and clear it on release. Encoding failures clear the supplied slot. The decoder returns borrowed views, including ordered value tokens, without materializing a second copy. This path is separate from display JSON. Never send these frames to a browser, logging or telemetry.

Version 3 uses four magic bytes `CLDF`, a little-endian 16-bit schema version, a little-endian 64-bit payload length, a postcard payload and a 32-byte BLAKE3 checksum covering the header and payload. Decoding validates version, exact length, integrity, event structure, causal direction and value nesting before exposing fields. The checksum detects corruption. Only accept host-created frames bound to an authorized manifest. The decoder does not authenticate a caller, prove map-key uniqueness, validate cross-frame order or enforce expiry.

An event carries its sequence, terminal index and optional causal predecessor. Matched join events also carry the lookup parent sequence. Source ordinals refer to snapshot slots. Records contain ordered schema names and roles, typed values, scoped variables, document and framing identifiers, private source-file identity and ordered envelope sections. A structural close preserves both its final context and the representative record with original failure attribution. Drops and rejections have separate tags. Value tokens preserve map order, floating-point bits, decimal scale and leap seconds. Containers nest at most 64 levels. The frame schema is independent of runtime record and spill layouts.

### Private capture storage during a run

With the executor debugger feature enabled, create a `debugger::store::Store` for a record selection on the walk thread. Supply the same run arbitrator, private spill directory and shutdown token used for preview. The producer must call `charge_read` before every read attempt, including probes for end of input. Push complete encoded terminal frames in sequence, including hidden outcomes. The store checks frame integrity, terminal and source indices, event count and encoded byte limits. The producer owns and budgets scratch space separately.

The store reserves resident pages before allocation. Under pressure it writes ordered bytes to one anonymous temporary file after reserving spill space. Sealing verifies the ordered digest over disk and memory before allowing a single pass through the frames. Consume the reader to EOF and clear returned scratch data. Failure during capture or reading invalidates the stream. Draining or dropping it closes the file and releases the live charges. Keep all bytes private, including file contents and scratch data.

A seal proves byte integrity only. A host still needs boundary and snapshot manifests, variable and resource bindings, proof of closure, expiry and a verified atomic commit before offering replay. No session artifact is published by the store.

### Verifying direct virtual input coverage

For a record selection before an eligible operator with a single direct virtual input, call `RunPolicy::capture_virtual_input`. The trusted host must supply a complete immutable snapshot in source order starting at row one, check the compiled schema and authorize its unredacted contents. Only unframed synthetic-context records are supported here. The API rejects intervening operators, post-dispatch requests, display selections and mismatched source bindings. A display batch cannot serve as its input.

Every attempt consumes scan and per-source allowance. Empty snapshots require one successful EOF check. When all rows fit but the probe exceeds a limit, the call releases the stream and returns an error. The byte ceiling includes ordered frames, compact JSON manifest and 32-byte seal. The host budgets scratch space independently.

The private version 2 manifest binds the producer revision, selector, plan and closure fingerprints, counts, limits and frame digest to a pre-dispatch observation. Recompute the frame digest while draining and verify against the original trusted seal. This proves traversal of the supplied snapshot only. External source completeness, operator outcomes and replay remain separate obligations.

Version 2 includes a private `static_inputs` map. The planner walks the typed target and admitted upstream expressions, including all route conditions even when the selected port is hidden from those branches. It collects only referenced `$vars` names. An effective channel override takes precedence over a declared default. The executor reads a missing value as null. Numeric values preserve floating-point bits and exact date or time components. Text defaults retain their runtime representation. The map counts toward the byte limit and is covered by the seal. If an edit starts reading a key missing from the original capture, recapture even when the declaration is unchanged. Removing a read is compatible when the remaining inputs and the upstream contract agree. Version 1 lacks this evidence and requires a fresh capture. Display batches retain their own format and never include this map.

A record selection currently refuses expressions reading runtime pipeline, source or record scopes and unverified external resources. It does not infer values for those contexts. The host must deny inputs containing credentials and protect the entire private artifact. No static value is added to network responses or provenance by this API.

### Recording direct operator outcomes

The optional executor debugger has a version 3 observation format for a row-local path fed by one virtual snapshot. The public recorder accepts direct after-stage observations only. Intermediate results require executor dispatch. The producer must validate source identity, schema, order and unframed context. The recorder stores supplied outcomes. A missing declared field aborts capture. A present null value occupies a field slot. The producer remains responsible for checking types and schema order. Only production dispatch can establish which outputs the compiled target actually produced. A valid observation seal cannot authorize replay or prove the producer included every matching branch.

Call `outcomes::Recorder::next_input` to retain each input. Return its one-based ordinal with the complete evaluation result to `finish_input` before requesting another row. A Transform supplies all emitted rows in evaluation order or records an explicit drop or rejection. An ordinary projection can emit only one row. Expanding programs are bounded by the compiled expansion ceiling. Only programs with a filter can record a drop. Empty fan-out returns an ordinary emission when no leaf rows remain. A Route supplies the matching branch names in declaration order. The default can only occur alone. An exclusive Route can return one branch. On evaluation failure record the rejection alone. Unconnected and unselected branches still count.

Parentless frames represent inputs. Each emitted copy, drop or rejection points to the input frame sequence and retains its source ordinal. Port ordinals refer to compiled order. Drops and rejections use index zero as a placeholder and do not increment a port count. One retained-event allowance covers the complete sequence including inputs. The final metadata and seal count against the byte ceiling. Missing outcomes, incorrect ordinals, invalid branches, quota loss or an unproven end of input prevent sealing.

The manifest binds the ordered stream to the producer, revision, plan, static reads, schemas, operator mode and complete output inventory. Empty snapshots and branches retain their declared schemas and explicit zero counts. `Session::commit_observations` uses the same verified private handoff as direct input storage. The observation manifest and the direct ingress manifest have distinct required fields and checksum domains. Neither is a display view.

### Retaining verified input after the run

The executor debugger feature provides a process-local `session::Session` for one complete direct virtual input. The trusted host authenticates the user, authorizes the workspace and session, and supplies opaque identities derived from those decisions. It must bind the input to its original owner and reserve one finite storage lease per handle under a shared host quota. Provide a private session directory separate from run cleanup, a revocation token and a monotonic lifetime. Budget a private scratch slot large enough for the larger of the compact JSON manifest and the largest frame.

`Session::commit` consumes the input while its run is alive. The byte allowance covers the manifest, 32-byte seal and ordered frames. The handoff writes to an anonymous file, drains and releases run storage, verifies counts and the ingress seal, synchronizes the file and checks the stored copy. Only successful return publishes the handle to the caller. Failed transfers leave no handle. The session keeps a file descriptor and fixed-size checks in memory. No payload-sized buffer, run spill lease or worker survives.

For each `visit`, derive current scope from the authenticated request. A mismatched scope cannot inspect or consume the handle. The engine verifies the file before the first callback, checks lifetime and revocation between frames, and checks the digest again at completion. Callbacks are private, synchronous and provisional. Discard their results if the visit fails. Never send the raw manifest or frames to the browser. Redact separately for inspection.

Signal revocation on authorization loss. Call `sweep` for idle sessions and `release` on explicit close, then return the reservation to the host. Expiry, revocation, cancelled reads, corruption and failed owner visits invalidate storage. No background task runs. The anonymous file closes on drop or process exit and there is no cross-process recovery or reopen API. This input evidence still lacks captured target outcomes and cannot establish baseline replay.

## Capture and comparison

Capture inline at the dispatch boundary. Preserve event order per port and any semantically relevant interleaving across ports. Record selected outcomes with their run-local event identities and explicit parent relationships where known. An absent relationship means unknown. Never infer correspondence from position, equal values or repeated source identifiers.

A display sample has a port, limit, coverage, redaction state and truncation reason. A replay capsule is an immutable ordered transcript with all required inputs for its declared scope, observed outcomes, context, compatibility metadata, lengths and checksums. Only publish after verifying every required arm and terminal marker. A truncated scan cannot prove closure. A complete individual record permits no claims about the rest of its group or file.

A replay session compiles a fresh target fragment with internal capsule ingress and capture outputs. First run the original fragment and check exact event, outcome and order equality against the captured baseline. On mismatch return a baseline failure. For an edit, compile the authoritative YAML normally and derive the compatible target fragment. The engine reports comparable outcomes and coverage. Klinx presents differences and labels an effect attributable to the edit only after baseline equality. Continuing downstream requires fresh execution.

### Private storage accounting

Use `Session::storage_report` or `RetainedExecution::storage_report` only after authorizing the entire capture. The engine checks the session scope, lifetime, revocation, cancellation and stored file before returning counts. The report includes hidden events and is private to the host. Never attach it to a terminal display page.

The report distinguishes encoded frame bytes, session file bytes including metadata and seal, peak charged frame pages and temporary spill bytes. The engine measures spill for this capture through the end of handoff, including any unread tail spilled under pressure. A resident run reports zero spill bytes even though its session file still occupies storage. The peak excludes host buffers and operator working memory.

`RetainedExecution::verify_baseline` returns the fresh run’s report on successful comparison. Its temporary artifact is already released on return. Storage placement and peak charges are excluded from the semantic comparison. Logical limits, ordered events and hidden outcomes still have to match.

## Running a path of Routes and Transforms

With the executor debugger feature enabled, pass a planner-derived before or after selection, a host-authorized virtual snapshot, private run resources and an encoding slot to `RunPolicy::dispatch_virtual_cut`. The executor accepts a single path from an unframed top-level virtual source through eligible Routes and row-local Transforms. The host checks value types and ownership. The executor checks compiled column order and metadata. Document, correlation, watermark and type-error threshold semantics are unsupported. The run opens no authored reader, writer or DLQ. A private spill directory is still required.

To inspect an operator inside a composition, select its full invocation chain and the authored node name. Both before and after selections can cross nested input bindings. The planner resolves the caller edge at each port and carries the compiled layouts in call order. The executor checks those layouts against the incoming record without rewriting it. Inspection suppresses source ordinals inside calls. A sibling invocation cannot reuse the handle even when both calls see identical data. A path requiring an upstream composition’s output still fails planning.

For a before selection, Clinker follows the compiled path to the selected input. It never binds or evaluates the selected operator. A synthetic `Input` terminal records each arriving row in order, with the exact source or intermediate frame as its parent. Both the producer event and the captured copy count against the budget. Upstream filters, rejections and sibling route copies stay private. A fail-fast error upstream aborts capture. An error that would occur in the selected operator has no effect on its input capture.

Inspect a before selection using grants for its input schema. Input pages omit source ordinals. Retained handles require the original phase for both inspection and baseline verification. A successful before-stage verification proves the original input stream reproduced. It establishes no evidence about the target’s outputs.

The private manifest assigns the selected target the first port indices. Each intermediate stage then receives a disjoint range in source order, including its unused ports. Its manifest records the schema, forwarded index, counts, drops and rejections. A rejection or drop uses the first index in that stage’s range. Each child points to its immediate input frame, including the exact Route copy it consumed. The engine captures all matches and follows only the edge selected by the planner. An intermediate filter or rejection ends that path without creating a target event.

A Transform uses the production evaluator and the compiled expansion ceiling. The recorder borrows each emitted row from the evaluation result in order and links it to the immediate input. A filter skip records one drop. A continuing evaluation failure records one rejection, including when expansion exceeds the authored ceiling. A capture limit reached during fan-out discards the entire capture. The capture budget covers retained frames. The host must budget temporary evaluation memory separately. The iterative walk can retain an unfinished expansion at each active depth. It processes one child path at a time.

A Transform output must have the complete compiled layout. An empty inner expansion introducing a new field can currently leave that column absent in production, leading to E314 at the next sink. Virtual execution returns a schema error and discards the capture in this case.

The shared Route row dispatcher evaluates the original compiled predicates with frozen static inputs. Every matching branch counts, including unconnected branches. A continuing predicate failure records one private rejection without partial matches. Fail-fast errors discard the whole capture. Diagnostics over 4096 bytes, encoding limits, cancellation and storage failures also prevent completion. A successful `Execution` can transfer its observations for private retention. Keep the distinction between executor results and producer-supplied observations when deciding what to trust. This entry point does not perform edited replay or general DAG execution.

## Inspecting a retained execution

Use `Execution::retain` to hand off an actual dispatch result to private storage. This returns a `RetainedExecution` with the same session ownership, expiry and release rules as other private evidence. Generic observations cannot be converted into this handle. A host must authenticate the current principal, workspace and session, authorize the selected output and derive fresh field grants for each read. Never accept grants or a snapshot revision directly from the browser.

Call `RetainedExecution::inspect` with the same compiled selection and phase, authorized revision, visible terminal, count ceiling and cancellation token. Reserve a private read slot that fits the manifest and largest frame, including hidden outcomes. A separate display slot limits the response. The session verifies the full bounded artifact even for a short prefix. A failed storage read invalidates the handle. Send only the returned JSON slice after a successful read.

Version 1 returns complete newline-delimited events with terminal index, outcome and optional cells. The page reports its event count, restriction status and whether it ended at completion, a row limit or a byte limit. Completion refers only to this output. A Transform distinguishes rows, drops and rejections. Only a directly fed top-level Transform displays its one-based input ordinal. Multi-stage paths omit ordinals to protect hidden intermediate activity. Rejection text stays private. A Route displays only rows emitted to the requested branch. It omits source ordinals, hidden matches and failures that have no destination. A grant authorizes one exact scalar field on one terminal. Numeric text preserves browser precision. Containers stay omitted, and engine metadata, record variables, source paths and document context never enter the display projection.

A host with the optional `InspectInput` capability can follow one original input through a single-source preview using `Selection::inspect_input`. Authorize the relationship between that exact input and the selected terminal before issuing an `InputDisplay` grant. Bind the one-based ordinal to the immutable source and snapshot revision. Refuse arbitrary client ordinals. Field and terminal grants still apply. This separate query uses retained origin evidence and preserves the ordinary event format, including ordinal suppression. It verifies the underlying storage and selects descendants before applying the display limit. A complete page can contain several descendants. Do not pair them by position. An empty page establishes no cause of absence, and a partial page cannot exclude further descendants.

## Checking retained evidence

Use `Session::matches_snapshot` for a host-owned direct virtual input. Budget separate buffers for reading the largest retained frame or manifest and encoding the largest candidate input. Both are cleared on return. The check includes the scoped producer, revision, original order, field metadata, record variables and every input value. Matching an empty stream still requires matching its producer and revision.

Use `Session::same_observations` to compare two retained observations under the same authorized scope. The check reads both files and compares their verified digests, including the full plan, selector, capture limits and ordered outcomes on hidden branches. Even a change of budget fails this strict comparison. Ingress alone is insufficient. These checks cannot establish how the producer obtained its results or grant access to replay. Recheck authorization before use.

### Reproducing the original execution

With the optional `debugger` feature, call `RetainedExecution::verify_baseline` on a retained Route or Transform path. Authorize the complete virtual snapshot and all outcomes, including hidden branches. Supply a fresh original cut, the same preview allowances, two scratch slots, a fresh run budget and a separate temporary storage lease. Connect permission loss and timeouts to run cancellation. The executor checks original access between phases and before returning success.

The check compares every input before dispatching the same borrowed rows. It then verifies the entire new artifact against the retained one, including hidden matches, drops, rejects and event order. Temporary evidence is discarded on return. Success applies to this call alone. This route requires the host to supply the immutable snapshot. Display samples and generic session handles cannot invoke this check.

### Reproducing a capture without the original source

Use `RetainedExecution::verify_retained` to repeat an original before or after selection from a private executor-issued capture. Authorize the complete capture, supply the current revision and resolve the original cut again. Use the same policy and limits, a new run budget and a separate temporary lease. The host must connect authorization loss and timeouts to cancellation. No source reader or host row slice is required.

The executor verifies the session file, then rebuilds one parentless input at a time against the compiled source layout. It checks column order and roles, restores scoped record variables, and rejects non-synthetic document context. Intermediate frames and hidden outcomes are evidence for comparison only. The shared production walk must reproduce the full ordered artifact, including EOF. No result is published before the retained file passes final readback and the complete observations compare equal.

Reserve separate read and encoding slots. Size the read slot for the largest frame or manifest. It bounds the encoded text of one row. Set `max_atoms` to limit the number of decoded value tokens per input, including nested container headers, map keys and variable values. Budget one reconstructed input and its container allocations alongside the operator working set. The token ceiling counts values, not bytes. The host receives only the temporary run’s storage report. This operation grants no permission to execute an edited target.

### Running an edited target

Compile the original and changed YAML separately and resolve the same after-stage record selector on each. Call `RetainedExecution::replay_edit` with the original `RetainedBaseline`, an `Edit` and the two host scratch slots. Authorize all original and edited outcomes. Provide distinct memory arbitrators, reserve private storage separately for each run and connect both cancellation signals to session termination and time limits.

The planner admits a changed row-local Transform or Route on a single path from one virtual source. The retained transcript supplies the selected input and the terminal set captures all outcomes. The planner checks ingress identity, column roles, frozen variable availability and identical limits. It refuses a newly required static value, changed input contract, unchanged target or unsupported shape. Before selections cannot supply this fragment. Nested edits that change the enclosing input contract or upstream path require recapture.

Every edit first runs the original target on its captured inputs and compares the entire resulting transcript with the authenticated baseline. Only after an exact match does the edited operator receive the same selected inputs in order. Neither pass executes the preceding operators. Both passes still read the private evidence. Use `Selection::verify` separately to re-execute the complete original path. Output sequence numbers are assigned anew because fan-out can change. Inspect the returned handle with the edited selection and current grants. Both handles share the original revocation signal and expiry. Release them separately. A failed edit never publishes a partial result.

For a direct target, each parentless frame is an input. For a chain, only rows on the selected port of the immediate predecessor reach the edited operator. Each pass copies ancestor evidence without binding ancestor evaluators. It preserves other branches, dropped records and rejections, even if no row reaches the target. Original terminal counts locate intermediate ports when the edit adds or removes branches. The executor tracks one parent mapping per stage and holds at most one selected input while it copies sibling outputs. Reserve one additional decoded row under the same token and frame limits for this case. A late limit discards the edited run.

### Reusing a boundary after an edit

Compare the newly compiled selection with the original at each affected boundary. An edit to a pricing expression can leave the preceding normalization and a parallel branch unchanged. The price step can use its captured inputs if compatible. Its old results describe the previous version, and a receipt computed from those results needs fresh evidence. A changed shared setting or input can affect more than one branch.

Keep the original selection with each retained handle. An unchanged planner comparison alone grants no access and does not rebind an old handle to a different plan. Recheck authorization, source revision, expiry and compatibility. A capture for one stage does not provide independently selectable handles for every earlier stage.

## Resource and privacy guarantees

Require finite per-session and per-run limits for rows, bytes, scan work, elapsed time, spill space and retention. Count encoded events, metadata, queues and decoding buffers. Charge retained state to the existing memory arbitrator, spill through existing managed storage and refuse oversized events before allocation. Every scope is limited by those budgets. A budget failure can produce an explicitly incomplete sample only. Commit a verified manifest atomically into private session storage under the host quota, releasing run storage. On cancellation, corruption, expiry, authorization loss, release or failure, invalidate handles and reclaim temporary and retained state. Sweep abandoned artifacts during recovery. Scope handles to the owning user, workspace and session. Apply access checks on every read and redact before returning samples.

Use fixed operation and outcome labels for metrics. Keep payloads, expressions, variable values, file names and credentials out of telemetry. OpenLineage describes provenance independently of the debug transcript. Checkpoint recovery restarts production work and DLQ recovery handles rejected records. Neither establishes a complete debugger input or grants permission to replay external effects.

### Finite batch completion and destinations

After checking `BatchCapability::CompletionSummary`, an authorized host can call `MultiCapture::summary` to read private counts. The operation distinguishes an initial capture, an edited replay and an unchanged downstream extension. Each summary covers only that execution. The source count includes empty snapshots. Input rows count each source once even when several arms reference it. Event and logical frame byte totals come from the shared execution meter, including intermediates, across all ports. They differ from retained or spilled bytes in `storage_report`.

Only the selected target contributes to emitted, dropped and rejected counts. An inclusive Route can emit more rows than it receives. A rejection before branch selection has no destination. Only an explicit drop event counts as dropped. A join without a matching row need not emit any event. A complete zero count is different from an unavailable summary. Never expose these private counts as page coverage or send them to telemetry or OpenLineage.

To follow a pinned driver, check `BatchCapability::DriverDestinations` and call `observed_terminals` with its source, one-based input ordinal and one flag per compiled terminal. Authorize all its destination associations first. For Route and Cull, the flags identify outputs reached by at least one descendant. They reveal no values, reasons or multiplicities. A failure clears all flags. Discard the result on error and resolve names again after edits.

Both operations check current access, scan the entire sealed target and poll for cancellation and expiry. Neither reads retained ingress or runs a baseline. Use `verify` to establish reproduction. A display limit has no bearing on these queries.

### Direct join contributions

Use `MultiCapture::inspect_parents` only after authorizing source associations for every frozen input. Optionally supply a driving source and its one-based ordinal. For each directly matched join emission the display includes a `lookup` object with `source` and a decimal string `input`. This identifies the source of the chosen build record. Repeated descendants of one source can share that identity. Missing metadata cannot explain the absence of a row. Follow later stages by driver and inspect the earlier join separately. Field grants remain independent.

Ordinary value inspection omits lookup evidence. The private version 3 `Joined` frame encodes both source origins and the immediate lookup parent alongside the probe parent. Earlier layouts require recapture. There is no import or interchange of these private streams.

### Immediate batch event links

Each source frame begins without a parent. In a finite multi-input capture, each Merge, Transform or Route emission carries the sequence of its incoming event. A Combine result carries the sequence of the probe event. A match also records the lookup event sequence. Both parents must precede the result. Multiple results can share one parent. A named port may skip sequence numbers because other ports emitted events between them.

These sequences are private to a single evaluation. Released intermediate pages cannot be reopened by sequence, and sequence numbers from another evaluation cannot establish correspondence. Field grants and source inspection do not expose private event links. The private Reshape test exercises typed frames before and after forced spill, independently of batch admission.

### Complete virtual partitions

With the executor’s optional `debugger` feature, call `Preview::partition_inputs(&program, &target)` for a top-level boundary whose data path includes Reshape or Cull. This is a separate opt-in for a trusted host. A record selection, a partial source listing or a displayed page cannot authorize a complete partition. The ordinary `multi_inputs` API continues to reject grouped operators.

Bind the exact set of authorized virtual inputs with `MultiSelection::bind`. Confirm end of input on every source and account for those reads. Never treat a truncated sample as a complete upstream dataset. Call `capture` on the resulting input set. For an edit, compile the new plan in the same host, select and bind again, then call `MultiCapture::replay` against the retained original. Resolve terminal names independently before granting fields on each side. No configured output writers are invoked.

Reshape accepts a scalar comparison between fields or literals and literal field assignments. Cull accepts one direct comparison of `count(*)` with an integer. Other expressions that require additional execution state or unbounded expansion fail selection.

The internal Reshape batch path groups complete inputs by first occurrence of each key and stably sorts within each group. A child retains the triggering event even when the original input frame was read from disk. An incomplete source, failed reservation or rule conflict prevents the batch from returning results. The directory and one active group must fit the budget.

Each private batch reuses its rule evaluators across groups. The batch reserves space for restoring the largest input row, including nested containers and private variables, while retaining its sort and rule caches. These estimates and the ledger peak describe managed storage. They do not predict total process memory.

Grouped execution also checks the shared process memory limit when entering a Reshape or Cull, after sealing the groups, after evaluating a group of at least 64 rows and before returning the batch. During collection, restoration and emission it checks every 64 combined row operations. The check uses the existing arbitrator and its highest sampled resident reading. Caller-owned virtual inputs, the host and other live captures contribute to this reading. On platforms without process readings the ledger still applies.

An over-limit sample refuses the attempted execution with a budget error. Spilling cannot undo an observed process peak. Previously sealed results remain available for authorized inspection until release, expiry or revocation. A new run needs enough headroom for the process and all retained inputs. These polls cannot prevent a short-lived allocation between samples or enforce an operating-system memory ceiling.

The internal Cull evaluation checks a direct integer comparison against `count(*)` on one complete group. It evaluates the decision before sorting. All rows in that group keep their values and go to the same output. A removed row still has a driving event. Other aggregate expressions are refused.

Grouped selection uses compiled dependency edges and terminal names. A complete input binding requires every named snapshot with confirmed EOF. An edited replay rechecks the retained baseline and compares source revisions and ordered contents. Exact, case-sensitive grants on the selected grouped terminal can expose `$meta.synthetic`, `$meta.synthesized_by` and `$meta.mutated_by` when the compiled declaration and typed audit metadata agree. Absent grants omit those columns. Rule labels and source ordinals still do not authorize navigating to a parent event.

### Inspecting later stages while paused

For an authorized downstream visit, bind the same complete virtual inputs to a selection from the original compiled program. Call `MultiCapture::capture_downstream` on the paused capture. The requested selection must extend the original dependency path with one or more unary transforms, routes, Reshape or Cull stages. The caller still checks the requested edge and output port and grants the fields independently. The executor checks the original program identity, source revisions and ordered input digests, verifies the pause and reproduces the requested target from frozen inputs.

Use `replay` on the downstream capture to compare a newly compiled draft at that target. All three results share the original deadline, memory arbitrator, walk reclaim set and spill quota. Release transient comparisons when leaving a step. A failed attempt can spill earlier pages but does not discard earlier sealed results. Authorization, cancellation and expiry checks continue to apply.

### Inspect the original associated with a synthesized row

Use `MultiCapture::inspect_with_triggers` only with permission to show driving and lookup associations and the relationship between a child and its trigger. This operation accepts at most 100 displayed events. It requires a terminal-specific grant for the typed synthetic audit flag to expose any links. Other projections continue to work without this capability.

The returned array accompanies one display page. At zero-based offset *i*, a nonzero byte names the one-based position of the original output corresponding to the same incoming event as child *i*. This is the original after any Reshape mutations. It is not a before-image. Zero means no proven link on the page. Only direct Reshape outputs supply relationships. Never apply the array after reordering the events. Map a filtered selection back to its original display offset first.

The mapper uses fixed stack space for at most 100 immediate input identities and 100 positions. It indexes only complete projected rows and exposes no internal sequence numbers. It introduces no live operator state, production routing changes or extra telemetry.

### Identify a grouped input event

For a single authorized driving record, use `MultiCapture::inspect_group_history` on each direct Reshape or Cull terminal. Authorize source, lookup and immediate event associations and supply a grant for `$meta.synthetic` on every output. Discard the mapping if any input or output page is incomplete or belongs to a different plan, snapshot, driver or invocation. Keep the original event order. Each nonzero byte names the one-based position within the incoming events for this driver at the current operation. It never identifies a production record or a reusable replay boundary.

The admitted Reshape emits each original and any children. Cull orders complete groups and emits each input once across the kept and removed streams. Thus the sorted distinct immediate parent sequences recover the driver’s arrival order, including ties in the business sort keys. An original and its children share that parent. The fixed stack index covers at most eight emissions across the combined terminals and returns no links on overflow or missing parents. It runs inside the existing authenticated projection pass and retains no records or variable-size state. Other operator kinds have no such guarantee. This projection adds no operator execution, changes to routing, lineage metadata or telemetry lifecycle.

### Why a driving record stopped at a join

Check for `BatchCapability::JoinStops`. Authorize the source association, lookup multiplicity and filter outcomes for both inputs before calling `InputSet::capture_following_join` with the source address and its one-based ordinal. The selected target must be a supported Combine. The result includes the ordinary output capture and three counts for this execution.

| Counter | What the operator observed |
| --- | --- |
| `unmatched` | A probe found no qualifying match and the miss policy skipped it. |
| `filtered_matches` | The join body filtered a qualifying pair. Each filtered match counts separately. |
| `filtered_misses` | A probe missed, the operator filled the lookup fields with nulls and the body filtered that result. |

A driver may reach the join more than once. Some pairs may emit even when other pairs were filtered. Zeroes on an empty page leave the cause unknown. The driver might never have reached the join. The counters carry no lookup values or event links. They are available only after a successful capture and cannot be recovered from a retained output or reused for a revised draft.

### Which pairs did the join body filter out?

Check for `BatchCapability::FilteredJoinPairs` and authorize both input relationships and the filter decisions. Keep the original direct Combine with `capture_with_ingress`. Call `retained_filtered_matches` with the owner's current access. Enumerate the one-based driver and lookup positions in that order, regardless of alias order. Use the positions only with complete input pages in capture order from the same pause. Sorting a table must preserve that original index.

For example, a lookup row can appear three times after an earlier join. Filtering the first two events and emitting the third gives two filtered pairs with distinct lookup positions, even when all three share the same source and ordinal. Only qualifying matches that reach the body and fail its filter produce pairs. A failed key or residual predicate, skipped miss and filtered null-filled miss have no matched lookup event.

An empty iterator means no matched pair was filtered. An absent map means the stage is ineligible or an input exceeded 100 events. Access without retained inputs is denied. Expiry, revocation, cancellation, release or a different revision invalidate the query. It contains no field values, source identifiers or private sequence numbers. Never infer permissions from the presence of a capability or apply an original map to an edited run.

The inline map uses 100 words of 128 bits, independent of input volume and match count. No collection grows with the number of filtered pairs. The two retained input streams use the existing spillable transcript budget. This is private inspection evidence. The engine neither emits filtered rows nor includes these decisions in a portable recording.

### What happened to an unmatched driver

When the host advertises `BatchCapability::RetainedJoinMisses`, query `MultiCapture::retained_join_misses` under the same retained-input permissions and limits as filtered pairs. Each result identifies the one-based driver event from the original pause. Preserve its position when sorting or swapping the displayed inputs. A repeated source ordinal can identify several different events.

`Skipped` means the body did not run. With null-filled lookup fields the body can reject the row (`Filtered`) or emit it (`Emitted`). A miss has no lookup parent. It does not distinguish a missing key from a failed residual condition. A failed execution supplies no such decision. An empty iterator records no misses, while an absent map leaves the result unknown.
