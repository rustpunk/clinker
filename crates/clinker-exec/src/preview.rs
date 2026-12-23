//! Synchronous finite preview for trusted hosts.
//!
//! Compile only in a restricted worker with an admitted workspace and
//! environment. Parsing may interpolate environment variables and compilation
//! can resolve workspace files. Execution accepts immutable virtual inputs
//! only and never activates configured readers, sinks or external effects.
//! Keep diagnostics, grants, scoped identifiers, handles and storage private.
//! Authorize every operation anew, including access to hidden results.
//! Only display pages are intended for presentation to that user.
//!
//! # Example
#![doc = include_str!("preview/example.md")]

mod error;
mod multi;
pub use crate::executor::debugger::{
    display::Grant,
    sample::{ReadFailure, Snapshot},
    session::{
        Scope, StorageReport,
        inspection::{End, Page},
    },
};
use crate::pipeline::shutdown::ShutdownToken;
use crate::{
    executor::{
        PreviewPolicy, RunPolicy,
        debugger::{
            ingress::Resources,
            outcomes,
            session::{
                Lease,
                inspection::{
                    self, RetainedExecution,
                    baseline::{Edit, RetainedBaseline},
                },
            },
            transcript,
        },
    },
    pipeline::memory::MemoryArbitrator,
};
pub use clinker_core_types::Diagnostic;
use clinker_plan::plan::{
    CompiledPlan,
    debugger::{
        ObservationIdentity,
        cut::{self, Cut, Policy},
    },
};
pub use clinker_plan::{
    config::{CompileContext, PipelineConfig, composition::AuthoredNodeAddress, parse_config},
    plan::{
        EffectiveRuntimeVariables,
        debugger::{
            Boundary, Port, ReplayEligibility, ReplayRequirement, Selector,
            cut::{Limits, Phase},
        },
    },
};
pub use clinker_record::{Record, Value};
pub use error::Error;
pub use multi::{Arm, InputSet, MultiCapture, MultiSelection, MultiStorageReport};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    path::Path,
    sync::Arc,
    time::Duration,
};

/// Exact protocol and artifact requirements for one host integration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Versions {
    /// Host operation contract.
    pub protocol: u16,
    /// Bounded display page encoding.
    pub display: u16,
    /// Private execution evidence.
    pub capsule: u16,
    /// Private binary frame encoding.
    pub frame: u16,
}

/// The sole supported version tuple. Reject skew before opening a session.
pub const VERSIONS: Versions = Versions {
    protocol: 1,
    display: inspection::VERSION,
    capsule: outcomes::VERSION,
    frame: transcript::VERSION,
};

/// Execution classes supported by this build. Individual selections may
/// require stronger evidence than their operator class suggests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Capability {
    /// Before-stage inspection.
    Before,
    /// After-stage inspection.
    After,
    /// Complete unframed input supplied by the host.
    SingleVirtualSource,
    /// Deterministic independent transforms.
    RowTransform,
    /// Deterministic branch selection.
    RowRoute,
    /// Inspect a single authorized snapshot input on a visible terminal.
    InspectInput,
    /// Reproduce a complete original.
    Baseline,
    /// Isolated edit after successful reproduction.
    Edit,
}

/// No external I/O capability is granted by this list.
pub const CAPABILITIES: &[Capability] = &[
    Capability::Before,
    Capability::After,
    Capability::SingleVirtualSource,
    Capability::RowTransform,
    Capability::RowRoute,
    Capability::InspectInput,
    Capability::Baseline,
    Capability::Edit,
];

/// Finite host reservation. Reserve the operator working set, scratch
/// buffers and two decoded rows separately. Apply a worker deadline.
#[derive(Clone, Copy)]
pub struct Budget {
    /// Aggregate reads (including EOF), events and encoded bytes.
    pub limits: Limits,
    /// Memory for each run's retained frame pages.
    pub memory: NonZeroU64,
    /// Per-run temporary spill quota.
    pub spill: NonZeroU64,
    /// Per-row token bound for private reconstruction.
    pub atoms: NonZeroUsize,
    /// Lifetime of committed evidence.
    pub lifetime: Duration,
}

/// Cloneable cooperative stop signal. Use a fresh signal for each request.
#[derive(Clone)]
pub struct Cancel(ShutdownToken);
impl Cancel {
    /// Signal all clones of this token.
    pub fn request(&self) {
        self.0.request();
    }
}
impl Default for Cancel {
    fn default() -> Self {
        Self(ShutdownToken::detached())
    }
}

/// Authenticated caller and authorized immutable input for this request.
pub struct Access<'a> {
    /// Derived from current host authorization.
    pub scope: Scope,
    /// Host digest of the immutable source.
    pub revision: [u8; 32],
    /// Per-operation interrupt.
    pub cancel: &'a Cancel,
}

/// Negotiated host session. The host supplies a vetted private directory,
/// reserves space for each live handle and one temporary comparison, and
/// signals revocation on loss of access.
pub struct Preview<'a> {
    budget: Budget,
    root: &'a Path,
    revoked: Cancel,
    identity: Arc<()>,
}

impl<'a> Preview<'a> {
    /// Refuse version skew before compilation or input access.
    pub fn negotiate(
        versions: Versions,
        budget: Budget,
        root: &'a Path,
        revoked: Cancel,
    ) -> Result<Self, Error> {
        if versions != VERSIONS {
            return Err(Error::Version);
        }
        if budget.lifetime.is_zero() {
            return Err(Error::Expired);
        }
        if revoked.0.is_requested() {
            return Err(Error::Denied);
        }
        Ok(Self {
            budget,
            root,
            revoked,
            identity: Arc::new(()),
        })
    }

    /// Use the canonical compiler and retain its warnings. Compiler diagnostics
    /// can contain private source text or paths. Sanitize at the host boundary.
    pub fn compile(
        &self,
        config: &PipelineConfig,
        context: &CompileContext,
        variables: EffectiveRuntimeVariables,
    ) -> Result<Program, Error> {
        if self.revoked.0.is_requested() {
            return Err(Error::Denied);
        }
        let (plan, diagnostics) = config
            .compile_with_diagnostics(context)
            .map_err(Error::Compile)?;
        let observed = plan
            .debug_observation_identity(&variables)
            .map_err(Error::Resolve)?;
        Ok(Program {
            identity: self.identity.clone(),
            plan,
            diagnostics,
            variables,
            observed,
        })
    }

    /// Grant one virtual input and resolve a canonical authored boundary.
    pub fn select<'p>(
        &'p self,
        program: &'p Program,
        source: AuthoredNodeAddress,
        target: Selector,
        phase: Phase,
    ) -> Result<Selection<'p>, Error> {
        if !Arc::ptr_eq(&program.identity, &self.identity) {
            return Err(Error::Denied);
        }
        let selected = Selection {
            host: self,
            program,
            policy: Policy {
                virtual_inputs: vec![source],
            },
            target,
            phase,
        };
        selected.cut()?;
        Ok(selected)
    }

    fn resources(&self, access: &Access<'_>) -> Result<Resources<'_>, Error> {
        let budget = Arc::new(MemoryArbitrator::with_policy(
            self.budget.memory.get(),
            0.8,
            0.6,
            MemoryArbitrator::default_policy(),
        ));
        budget
            .set_max_spill_bytes(self.budget.spill.get())
            .map_err(|_| Error::Budget)?;
        Ok(Resources {
            budget,
            root: self.root,
            cancel: access.cancel.0.clone(),
        })
    }

    fn lease(&self) -> Lease<'_> {
        Lease {
            root: self.root,
            bytes: self.budget.limits.bytes,
            lifetime: self.budget.lifetime,
            revoked: self.revoked.0.clone(),
        }
    }
}

/// Immutable compiled authority, effective variables and planner observation.
pub struct Program {
    identity: Arc<()>,
    plan: CompiledPlan,
    diagnostics: Vec<Diagnostic>,
    variables: EffectiveRuntimeVariables,
    observed: ObservationIdentity,
}
impl Program {
    /// Non-fatal diagnostics from successful compilation.
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }
    /// Declared profile roles at an exact invocation. Authorize field names
    /// before including any resulting metadata in a display projection.
    pub fn field_roles(
        &self,
        address: &AuthoredNodeAddress,
    ) -> std::collections::BTreeMap<String, clinker_plan::config::FieldRole> {
        self.plan.debug_field_roles(address)
    }
    /// Discover invocation-scoped nodes, ordered ports and local requirements.
    pub fn boundaries(&self) -> Vec<Boundary<'_>> {
        self.plan.debug_boundaries()
    }
}

/// Private committed evidence. The host owns handle lookup, expiry sweeps
/// and release. Dropping the handle closes its anonymous storage.
///
/// A display projection cannot be promoted to executable evidence.
/// ```compile_fail,E0308
/// use clinker_exec::preview::{Capsule, Page};
/// fn promote(page: Page<'_>) -> Capsule { page }
/// ```
pub struct Capsule(RetainedExecution, Arc<()>, Operation);
impl Capsule {
    /// Release immediately, including on sign-out.
    pub fn release(&mut self) {
        self.0.release()
    }
    /// Check expiry and revocation even when idle.
    pub fn sweep(&mut self) -> Result<(), Error> {
        self.0.sweep().map_err(Into::into)
    }
}

/// One checked preview selection. Resolve again after every edit.
pub struct Selection<'a> {
    host: &'a Preview<'a>,
    program: &'a Program,
    policy: Policy,
    target: Selector,
    phase: Phase,
}

/// Display request for a single terminal. Empty grants mask all values.
pub struct Display<'a> {
    /// Ordered terminal index.
    pub terminal: usize,
    /// Current host-authorized scalar cells.
    pub grants: &'a [Grant<'a>],
    /// Maximum number of complete display events.
    pub limit: NonZeroU64,
}

/// Independent host grant to associate one source input with this display.
pub struct InputDisplay<'a> {
    /// One-based input in the sole authorized virtual source.
    pub input: NonZeroU64,
    /// Current terminal, field grants and display limit.
    pub display: Display<'a>,
}

impl Selection<'_> {
    fn cut(&self) -> Result<Cut<'_>, Error> {
        if self.host.revoked.0.is_requested() {
            return Err(Error::Denied);
        }
        self.program
            .plan
            .preview_cut(cut::Request {
                observed: &self.program.observed,
                variables: &self.program.variables,
                target: self.target.clone(),
                phase: self.phase,
                capture: cut::Capture::Record,
                limits: self.host.budget.limits,
                policy: &self.policy,
            })
            .map_err(Into::into)
    }

    fn check(&self, capsule: &mut Capsule) -> Result<(), Error> {
        if !Arc::ptr_eq(&self.host.identity, &capsule.1) {
            return Err(Error::Denied);
        }
        capsule.sweep()
    }

    fn policy(&self) -> RunPolicy {
        RunPolicy::new(
            NonZeroUsize::MIN,
            PreviewPolicy::RecordsPerSource(self.host.budget.limits.scan),
        )
    }

    /// Create a null-filled record using the exact compiled virtual source
    /// layout. Populate and validate host values before providing the snapshot.
    pub fn empty_row(&self) -> Result<Record, Error> {
        let cut = self.cut()?;
        let schema = cut
            .steps()
            .first()
            .and_then(|s| s.direct_record_schema)
            .ok_or(Error::Unsupported)?;
        Ok(Record::new(
            schema.clone(),
            vec![Value::Null; schema.column_count()],
        ))
    }

    /// Only successful EOF, handoff and readback yield a capsule. No
    /// production source, output writer or external effect is activated.
    pub fn capture(
        &self,
        access: &Access<'_>,
        input: Snapshot<'_>,
        scratch: &mut [u8],
    ) -> Result<Capsule, Error> {
        scratch.fill(0);
        if input.revision != access.revision {
            return Err(Error::Incompatible);
        }
        let execution = self.policy().dispatch_virtual_cut(
            self.cut()?,
            input,
            self.host.resources(access)?,
            scratch,
        )?;
        Ok(Capsule(
            execution.retain(access.scope, self.host.lease(), scratch)?,
            self.host.identity.clone(),
            Operation::Capture,
        ))
    }

    /// Sample a committed terminal. Check page coverage and restriction
    /// status before display. The page grants no replay authority.
    pub fn inspect<'b>(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        display: Display<'_>,
        read: &mut [u8],
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.inspect_subset(
            capsule,
            access,
            display,
            inspection::Association::Default,
            read,
            output,
        )
    }

    /// Include the original one-based source ordinal for each visible event.
    /// Use only after authorizing every association for the sole virtual source
    /// in this snapshot. An ordinal can repeat and is never a cross-source key.
    /// This does not relax the terminal, field or display limits.
    pub fn inspect_with_origins<'b>(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        display: Display<'_>,
        read: &mut [u8],
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.inspect_subset(
            capsule,
            access,
            display,
            inspection::Association::All,
            read,
            output,
        )
    }

    /// Return the visible events descending from one authorized, one-based
    /// source ordinal in this exact snapshot. The host must authorize the
    /// association itself in addition to terminal and field access. Never
    /// accept an arbitrary ordinal or reuse it across snapshot revisions.
    /// Multiple descendants are independent. An empty page says nothing
    /// about other branches or the reason for absence.
    pub fn inspect_input<'b>(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        request: InputDisplay<'_>,
        read: &mut [u8],
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        self.inspect_subset(
            capsule,
            access,
            request.display,
            inspection::Association::Only(request.input),
            read,
            output,
        )
    }

    fn inspect_subset<'b>(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        display: Display<'_>,
        association: inspection::Association,
        read: &mut [u8],
        output: &'b mut [u8],
    ) -> Result<Page<'b>, Error> {
        read.fill(0);
        output.fill(0);
        self.check(capsule)?;
        capsule
            .0
            .inspect_for(
                inspection::Request {
                    scope: access.scope,
                    cut: &self.cut()?,
                    revision: access.revision,
                    terminal: display.terminal,
                    grants: display.grants,
                    limit: display.limit,
                },
                association,
                &access.cancel.0,
                read,
                output,
            )
            .map_err(Into::into)
    }

    fn baseline(&self, access: &Access<'_>) -> Result<RetainedBaseline<'_>, Error> {
        Ok(RetainedBaseline {
            scope: access.scope,
            policy: self.policy(),
            cut: self.cut()?,
            revision: access.revision,
            max_atoms: self.host.budget.atoms,
            resources: self.host.resources(access)?,
            lease: self.host.lease(),
        })
    }

    /// Reproduce every event, including hidden outcomes. The returned
    /// fixed-size report is private accounting, never a source for replay.
    pub fn verify(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<StorageReport, Error> {
        read.fill(0);
        encode.fill(0);
        self.check(capsule)?;
        capsule
            .0
            .verify_retained(self.baseline(access)?, read, encode)
            .map_err(Into::into)
    }

    /// Reproduce the original target before running the newly compiled target.
    /// Both passes use retained inputs without executing preceding stages.
    /// Use `verify` for a separate full-path check.
    /// Both selections must belong to this negotiated session.
    pub fn replay(
        &self,
        capsule: &mut Capsule,
        access: &Access<'_>,
        edited: &Selection<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<Capsule, Error> {
        read.fill(0);
        encode.fill(0);
        self.check(capsule)?;
        if !std::ptr::eq(self.host, edited.host) {
            return Err(Error::Incompatible);
        }
        let edit = Edit {
            cut: edited.cut()?,
            resources: self.host.resources(access)?,
            root: self.host.root,
            bytes: self.host.budget.limits.bytes,
        };
        Ok(Capsule(
            capsule
                .0
                .replay_edit(self.baseline(access)?, edit, read, encode)?,
            self.host.identity.clone(),
            Operation::Replay,
        ))
    }
}

/// Completed operation that produced a private handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// Original finite capture.
    Capture,
    /// Edited result after original comparison.
    Replay,
}

/// Private, fixed-size completion summary including hidden results.
/// Never use these counters as input evidence or publish them as lineage.
pub struct Summary {
    /// Operation which finished.
    pub operation: Operation,
    /// Selected phase.
    pub phase: Phase,
    /// Whole-capture storage and event counters.
    pub storage: StorageReport,
}

impl Selection<'_> {
    /// Authenticate and verify the entire committed artifact before returning
    /// accounting. Requires access to all outcomes, including hidden ports.
    pub fn summary(&self, capsule: &mut Capsule, access: &Access<'_>) -> Result<Summary, Error> {
        self.check(capsule)?;
        capsule
            .0
            .authorize(access.scope, &self.cut()?, access.revision)?;
        let storage = capsule.0.storage_report(access.scope, &access.cancel.0)?;
        Ok(Summary {
            operation: capsule.2,
            phase: self.phase,
            storage,
        })
    }
}
