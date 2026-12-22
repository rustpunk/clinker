use super::{Diagnostic, ReplayRequirement};
use crate::executor::debugger::{
    ingress, outcomes,
    session::{self, inspection::baseline},
    store, transcript,
};
use clinker_plan::plan::debugger::{
    ResolveError,
    cut::{CutError, ReplayRefusal},
};

/// Host decisions never depend on parsing diagnostic messages.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Unsupported protocol or artifact version.
    Version,
    /// Private canonical compiler diagnostics.
    Compile(Vec<Diagnostic>),
    /// The authored identity or port could not be resolved.
    Resolve(ResolveError),
    /// The selected operator requires additional capabilities.
    Requirement(ReplayRequirement),
    /// Unsupported execution shape.
    Unsupported,
    /// Wrong session or access withdrawn.
    Denied,
    /// Retention deadline elapsed.
    Expired,
    /// Handle was closed.
    Released,
    /// Interrupt requested.
    Cancelled,
    /// No complete input or observation.
    Incomplete,
    /// Input, layout or plan changed.
    Incompatible,
    /// Original outcomes did not reproduce.
    Diverged,
    /// Logical limit, scratch space, storage quota or memory exhausted.
    Budget,
    /// Private storage unavailable.
    Storage,
    /// Evaluation or input read failed.
    Execution,
}

impl From<CutError> for Error {
    fn from(e: CutError) -> Self {
        match e {
            CutError::Resolve(e) => Self::Resolve(e),
            CutError::Unsupported(_, r) => Self::Requirement(r),
            CutError::Denied(_) => Self::Denied,
            CutError::SourceLimit => Self::Budget,
            CutError::Incomplete | CutError::Empty => Self::Incomplete,
            CutError::WrongPhase => Self::Unsupported,
        }
    }
}
impl From<store::Error> for Error {
    fn from(e: store::Error) -> Self {
        use store::Error::*;
        match e {
            Policy => Self::Unsupported,
            Stopped(_) | Quota | Memory | Capacity => Self::Budget,
            Cancelled => Self::Cancelled,
            Invalid => Self::Incompatible,
            Io | Failed => Self::Storage,
        }
    }
}
impl From<session::Error> for Error {
    fn from(e: session::Error) -> Self {
        use session::Error::*;
        match e {
            Denied | Revoked => Self::Denied,
            Cancelled => Self::Cancelled,
            Released => Self::Released,
            Expired => Self::Expired,
            Capture(e) => e.into(),
            Capacity | Quota => Self::Budget,
            Invalid => Self::Incompatible,
            Io => Self::Storage,
        }
    }
}
impl From<outcomes::Error> for Error {
    fn from(e: outcomes::Error) -> Self {
        use ingress::Failure as In;
        use outcomes::Error::*;
        match e {
            Unsupported | Input(In::Unsupported) => Self::Unsupported,
            Storage(e) | Input(In::Storage(e)) => e.into(),
            Encoding(e) | Input(In::Encoding(e)) => match e {
                transcript::Error::Capacity | transcript::Error::Depth => Self::Budget,
                transcript::Error::Version => Self::Version,
                transcript::Error::Invalid | transcript::Error::Checksum => Self::Incompatible,
            },
            Coverage | Input(In::Read(super::ReadFailure::Incomplete)) => Self::Incomplete,
            Input(In::Read(super::ReadFailure::Source)) | FailFast => Self::Execution,
            Schema | Port | Input(In::Binding) => Self::Incompatible,
            Manifest | Input(In::Manifest) => Self::Budget,
        }
    }
}
impl From<baseline::Error> for Error {
    fn from(e: baseline::Error) -> Self {
        use baseline::Error::*;
        match e {
            Session(e) => e.into(),
            Dispatch(e) => e.into(),
            Fragment(ReplayRefusal::Unsupported) => Self::Unsupported,
            Fragment(ReplayRefusal::Incompatible) | Input | Policy | SharedBudget => {
                Self::Incompatible
            }
            Diverged => Self::Diverged,
        }
    }
}
