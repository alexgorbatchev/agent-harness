use agent_parser::{LiveResult, ParsedEvent, TokenUsage};
use serde::Serialize;
use serde_json::Value;
use std::{borrow::Cow, fmt, path::PathBuf, time::Duration};

/// Default execution timeout for a harness request or session turn.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);

/// Default grace period after sending SIGINT on timeout before killing the process group.
pub const DEFAULT_INTERRUPT_GRACE: Duration = Duration::from_secs(5);

/// Supported native coding harnesses.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Harness {
    Claude,
    Codex,
    Agy,
}

/// Level of native support for explicitly disabling thinking.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingOffSupport {
    Supported,
    ExplicitModelOnly,
    Unsupported,
}

/// Native capabilities exposed by a harness.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct Capabilities {
    pub resume: bool,
    pub max_budget_usd: bool,
    /// Whether a run can be started as a named native agent.
    pub agent: bool,
    pub cost_usd: bool,
    pub output_schema: bool,
    pub clean_mode: bool,
    pub effort_levels: &'static [&'static str],
    pub thinking_off: ThinkingOffSupport,
}

impl Harness {
    /// Parse a harness identifier (`claude`, `codex`, `agy`, or `antigravity`).
    pub fn parse(name: &str) -> Result<Self, HarnessError> {
        match name {
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            "agy" | "antigravity" => Ok(Self::Agy),
            _ => Err(HarnessError::invalid_request(
                "--harness must be claude, codex, or agy",
            )),
        }
    }

    /// Canonical executable and output identifier.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }

    /// Environment variable controlling the harness's native home directory.
    pub const fn home_env_var(self) -> &'static str {
        match self {
            Self::Claude => "CLAUDE_CONFIG_DIR",
            Self::Codex => "CODEX_HOME",
            Self::Agy => "HOME",
        }
    }

    /// Static capability profile for this harness.
    pub const fn capabilities(self) -> Capabilities {
        match self {
            Self::Claude => Capabilities {
                resume: true,
                max_budget_usd: true,
                agent: true,
                cost_usd: true,
                output_schema: true,
                clean_mode: true,
                effort_levels: &["low", "medium", "high", "xhigh", "max"],
                thinking_off: ThinkingOffSupport::ExplicitModelOnly,
            },
            Self::Codex => Capabilities {
                resume: true,
                max_budget_usd: false,
                agent: false,
                cost_usd: false,
                output_schema: true,
                clean_mode: true,
                effort_levels: &["none", "minimal", "low", "medium", "high", "xhigh"],
                thinking_off: ThinkingOffSupport::Supported,
            },
            Self::Agy => Capabilities {
                resume: true,
                max_budget_usd: false,
                agent: true,
                cost_usd: false,
                output_schema: true,
                clean_mode: true,
                effort_levels: &["low", "medium", "high", "xhigh", "max"],
                thinking_off: ThinkingOffSupport::Unsupported,
            },
        }
    }
}

impl fmt::Display for Harness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Configuration baseline for a harness invocation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ConfigMode {
    #[default]
    Inherit,
    Clean,
}

/// Thinking override selection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Thinking {
    #[default]
    Auto,
    On,
    Off,
}

/// Session persistence and resume mode.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum SessionMode {
    /// Ephemeral single request with native session persistence disabled where supported.
    #[default]
    Fresh,
    /// Persistent session; continues `resume_id` when supplied.
    Session { resume_id: Option<String> },
}

/// Interpretation of optional input data attached to a prompt.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InputFormat {
    #[default]
    Text,
    Json,
}

/// UTF-8 schema text with an optional source path for resolving local `$ref` files.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SchemaInput {
    pub content: String,
    pub base_path: Option<PathBuf>,
}

impl SchemaInput {
    pub fn inline(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            base_path: None,
        }
    }

    pub fn from_file(content: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            content: content.into(),
            base_path: Some(path.into()),
        }
    }
}

/// Parameters for executing one request or session turn through a harness.
#[derive(Clone, Debug)]
pub struct RunRequest {
    pub harness: Harness,
    pub prompt: String,
    pub input: Option<String>,
    pub input_format: InputFormat,
    pub input_schema: Option<SchemaInput>,
    pub output_schema: Option<SchemaInput>,
    pub config_mode: ConfigMode,
    pub config_file: Option<PathBuf>,
    pub home_dir: Option<PathBuf>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub thinking: Thinking,
    pub work_dir: Option<PathBuf>,
    pub executable: Option<PathBuf>,
    pub timeout: Duration,
    pub interrupt_grace: Duration,
    pub session: SessionMode,
    pub max_budget_usd: Option<f64>,
    /// Native agent definition to run as, by name (Claude and Antigravity).
    pub agent: Option<String>,
}

impl RunRequest {
    /// Build a fresh request with default settings (`5m` timeout, `5s` interrupt grace).
    pub fn new(harness: Harness, prompt: impl Into<String>) -> Self {
        Self {
            harness,
            prompt: prompt.into(),
            input: None,
            input_format: InputFormat::Text,
            input_schema: None,
            output_schema: None,
            config_mode: ConfigMode::Inherit,
            config_file: None,
            home_dir: None,
            model: None,
            effort: None,
            thinking: Thinking::Auto,
            work_dir: None,
            executable: None,
            timeout: DEFAULT_TIMEOUT,
            interrupt_grace: DEFAULT_INTERRUPT_GRACE,
            session: SessionMode::Fresh,
            max_budget_usd: None,
            agent: None,
        }
    }
}

/// Whether the validated final answer is plain text or structured JSON.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    Text,
    Json,
}

/// Validated outcome of a successful harness execution.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunOutcome {
    pub harness: Harness,
    pub output_kind: OutputKind,
    pub output: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_cost_usd: Option<f64>,
}

impl RunOutcome {
    pub fn from_live(
        harness: Harness,
        native: &LiveResult,
        output: Value,
        output_kind: OutputKind,
    ) -> Self {
        Self {
            harness,
            output_kind,
            output,
            model: non_empty(&native.model),
            session_id: non_empty(&native.session_id),
            usage: native.usage.clone(),
            session_cost_usd: native.cost_usd,
        }
    }
}

/// Stable machine-readable error codes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    InvalidInput,
    InvalidSchema,
    InputInvalid,
    HarnessUnavailable,
    UnsupportedOption,
    ConfigurationFailed,
    BudgetExhausted,
    ModelFailed,
    HarnessFailed,
    OutputInvalid,
    TimedOut,
    Cancelled,
    OutputFailed,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::InvalidInput => "invalid_input",
            Self::InvalidSchema => "invalid_schema",
            Self::InputInvalid => "input_invalid",
            Self::HarnessUnavailable => "harness_unavailable",
            Self::UnsupportedOption => "unsupported_option",
            Self::ConfigurationFailed => "configuration_failed",
            Self::BudgetExhausted => "budget_exhausted",
            Self::ModelFailed => "model_failed",
            Self::HarnessFailed => "harness_failed",
            Self::OutputInvalid => "output_invalid",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
            Self::OutputFailed => "output_failed",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Surviving execution metadata attached to a failure when known.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct ErrorMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_cost_usd: Option<f64>,
}

impl ErrorMetadata {
    pub fn from_live(live: &LiveResult) -> Option<Self> {
        let meta = Self {
            session_id: non_empty(&live.session_id),
            model: non_empty(&live.model),
            usage: live.usage.clone(),
            session_cost_usd: live.cost_usd,
        };
        if meta.session_id.is_none()
            && meta.model.is_none()
            && meta.usage.is_none()
            && meta.session_cost_usd.is_none()
        {
            None
        } else {
            Some(meta)
        }
    }
}

/// Typed failure returned by harness validation, execution, or output delivery.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct HarnessError {
    pub code: ErrorCode,
    pub message: Cow<'static, str>,
    #[serde(flatten)]
    pub metadata: Option<Box<ErrorMetadata>>,
}

impl HarnessError {
    pub const fn new(code: ErrorCode, message: &'static str) -> Self {
        Self {
            code,
            message: Cow::Borrowed(message),
            metadata: None,
        }
    }

    pub const fn invalid_request(message: &'static str) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    pub const fn invalid_input(message: &'static str) -> Self {
        Self::new(ErrorCode::InvalidInput, message)
    }

    pub const fn invalid_schema(message: &'static str) -> Self {
        Self::new(ErrorCode::InvalidSchema, message)
    }

    pub const fn input_invalid(message: &'static str) -> Self {
        Self::new(ErrorCode::InputInvalid, message)
    }

    pub const fn unavailable(message: &'static str) -> Self {
        Self::new(ErrorCode::HarnessUnavailable, message)
    }

    pub const fn configuration(message: &'static str) -> Self {
        Self::new(ErrorCode::ConfigurationFailed, message)
    }

    pub const fn unsupported(message: &'static str) -> Self {
        Self::new(ErrorCode::UnsupportedOption, message)
    }

    pub const fn budget_exhausted(message: &'static str) -> Self {
        Self::new(ErrorCode::BudgetExhausted, message)
    }

    pub const fn model_failed(message: &'static str) -> Self {
        Self::new(ErrorCode::ModelFailed, message)
    }

    pub const fn harness(message: &'static str) -> Self {
        Self::new(ErrorCode::HarnessFailed, message)
    }

    pub const fn invalid_output(message: &'static str) -> Self {
        Self::new(ErrorCode::OutputInvalid, message)
    }

    pub const fn timed_out(message: &'static str) -> Self {
        Self::new(ErrorCode::TimedOut, message)
    }

    pub const fn cancelled(message: &'static str) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub const fn output_failed(message: &'static str) -> Self {
        Self::new(ErrorCode::OutputFailed, message)
    }

    /// Populate any known session ID, model, usage, and cost observed before failure.
    pub fn with_live_metadata(mut self, live: &LiveResult) -> Self {
        let Some(incoming) = ErrorMetadata::from_live(live) else {
            return self;
        };
        match &mut self.metadata {
            Some(existing) => {
                if existing.session_id.is_none() {
                    existing.session_id = incoming.session_id;
                }
                if existing.model.is_none() {
                    existing.model = incoming.model;
                }
                if existing.usage.is_none() {
                    existing.usage = incoming.usage;
                }
                if existing.session_cost_usd.is_none() {
                    existing.session_cost_usd = incoming.session_cost_usd;
                }
            }
            None => self.metadata = Some(Box::new(incoming)),
        }
        self
    }

    pub fn session_id(&self) -> Option<&str> {
        self.metadata.as_deref()?.session_id.as_deref()
    }

    pub fn model(&self) -> Option<&str> {
        self.metadata.as_deref()?.model.as_deref()
    }

    pub fn usage(&self) -> Option<&TokenUsage> {
        self.metadata.as_deref()?.usage.as_ref()
    }

    pub fn session_cost_usd(&self) -> Option<f64> {
        self.metadata.as_deref()?.session_cost_usd
    }
}

impl fmt::Display for HarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for HarnessError {}

/// Live event and native record hooks invoked during execution.
pub trait Observer {
    /// Called immediately after the child process is spawned.
    fn on_started(&mut self, harness: Harness) -> Result<(), HarnessError> {
        let _ = harness;
        Ok(())
    }

    /// Return `true` to receive untouched parsed native JSON records via `on_native_record`.
    fn wants_native_records(&self) -> bool {
        false
    }

    /// Called for each non-empty native JSON record read from harness stdout.
    fn on_native_record(&mut self, record: &Value) -> Result<(), HarnessError> {
        let _ = record;
        Ok(())
    }

    /// Called for each normalized `agent-parser` event decoded from a native record.
    fn on_event(&mut self, event: ParsedEvent) -> Result<(), HarnessError> {
        let _ = event;
        Ok(())
    }
}

/// An observer that ignores all streaming callbacks.
#[derive(Default)]
pub struct NoopObserver;

impl Observer for NoopObserver {}

/// Strip potentially sensitive native error details from a normalized `ParsedEvent`.
pub fn redact_event(event: &mut ParsedEvent) {
    if let Some(result) = &mut event.data.result {
        result.error_message.clear();
        if result.is_error {
            result.text.clear();
            result.has_text = false;
        }
    }
    if event.event_type == "error" {
        event.data.content = Some("Harness reported an error".into());
        event.data.native = None;
    }
}

fn non_empty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_owned())
}
