//! Stable host and protocol error codes.

macro_rules! host_codes {
    ($($(#[$attr:meta])* $variant:ident => $wire:literal),+ $(,)?) => {
        /// Codes operators can handle without inspecting English messages.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[non_exhaustive]
        pub enum HostErrorCode<'a> {
            $($(#[$attr])* $variant,)+
            /// An unclassified code supplied by the compiler, source reader or a harness adapter.
            /// A future release may promote a code to a named variant. Compare
            /// [Self::as_str] when relying on a specific spelling across releases.
            Other(&'a str),
        }

        impl<'a> From<&'a str> for HostErrorCode<'a> {
            fn from(code: &'a str) -> Self {
                match code {
                    $($wire => Self::$variant,)+
                    code => Self::Other(code),
                }
            }
        }

        impl<'a> HostErrorCode<'a> {
            /// The original code used on the wire.
            pub fn as_str(self) -> &'a str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Other(code) => code,
                }
            }
        }
    };
}

host_codes! {
    /// The run has no current native owner.
    Authority => "AUTHORITY",
    /// The caller disconnected before admission committed.
    Cancelled => "CANCELLED",
    /// The captured source, policy or catalogue changed before commit.
    CaptureChanged => "CAPTURE_CHANGED",
    /// Codex requires explicit opt-in.
    CodexOptInRequired => "CODEX_OPT_IN_REQUIRED",
    /// A continuation or revision is stale, or an idempotency key is already in use.
    Conflict => "CONFLICT",
    /// The request and retained identities or evidence disagree.
    Correlation => "CORRELATION",
    /// The run reached its pending delivery limit.
    DeliveryBusy => "DELIVERY_BUSY",
    /// The named harness requires explicit opt-in.
    HarnessOptInRequired => "HARNESS_OPT_IN_REQUIRED",
    /// The requested operation requires an unavailable host capability.
    HostCapability => "HOST_CAPABILITY",
    /// A request field violates a host constraint.
    InputConstraint => "INPUT_CONSTRAINT",
    /// The authored input failed validation.
    InputInvalid => "INPUT_INVALID",
    /// The input exceeds a resource limit.
    InputLimit => "INPUT_LIMIT",
    /// Stdio input could not be read.
    InputError => "INPUT_ERROR",
    /// A stdio line could not be decoded as a command.
    InvalidCommand => "INVALID_COMMAND",
    /// No retained record matches the requested identity.
    NotFound => "NOT_FOUND",
    /// The requested operator transition is unavailable in the current state.
    OperatorTransition => "OPERATOR_TRANSITION",
    /// An approved host policy refused the operation.
    Permission => "PERMISSION",
    /// A replay is already using this host's verification slot.
    ReplayBusy => "REPLAY_BUSY",
    /// The host reached its limit on active runs.
    RunCapacity => "RUN_CAPACITY",
    /// Native runtime or storage ownership is unavailable.
    RuntimeUnavailable => "RUNTIME_UNAVAILABLE",
    /// The active inventory changed during shutdown preparation.
    ShutdownActivityChanged => "SHUTDOWN_ACTIVITY_CHANGED",
    /// Repeated inventory changes prevented disconnect drainage.
    ShutdownActivityUnstable => "SHUTDOWN_ACTIVITY_UNSTABLE",
    /// Retirement has yet to complete.
    ShutdownPending => "SHUTDOWN_PENDING",
    /// The stdio host could not listen for shutdown signals.
    SignalListenerFailed => "SIGNAL_LISTENER_FAILED",
    /// The captured source cannot be read or verified.
    SourceUnavailable => "SOURCE_UNAVAILABLE",
    /// The host reached its limit on in-flight Starts.
    StartBusy => "START_BUSY",
    /// A Stop waiter expired while retirement was still unresolved.
    StopPending => "STOP_PENDING",
    /// An execution storage operation failed.
    Storage => "STORAGE",
    /// The engine cannot yet establish whether an operation committed.
    Uncertain => "UNCERTAIN",
    /// The source or operation falls outside native runtime support.
    Unsupported => "UNSUPPORTED",
    /// The authored AgSDL contract is unsupported.
    UnsupportedEdition => "UNSUPPORTED_EDITION",
}

impl crate::persistence::dto::EngineFailure {
    /// Classify a failure while retaining its original code and diagnostic fields.
    pub fn kind(&self) -> HostErrorCode<'_> {
        self.code.as_str().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_and_forwarded_codes_keep_their_wire_values() {
        let known = HostErrorCode::from("START_BUSY");
        assert_eq!(known, HostErrorCode::StartBusy);
        assert_eq!(known.as_str(), "START_BUSY");

        let forwarded = HostErrorCode::from("HARNESS_VERSION_INVALID");
        assert_eq!(forwarded, HostErrorCode::Other("HARNESS_VERSION_INVALID"));
        assert_eq!(forwarded.as_str(), "HARNESS_VERSION_INVALID");
    }
}
