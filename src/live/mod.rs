mod process;
mod protocol;

pub use process::{
    DEFAULT_CALL_TIMEOUT, DEFAULT_SHUTDOWN_GRACE, LiveEnvironment, LiveFailure, LiveLaunchOptions,
    LiveProcess, LiveReply, ProcessHooks, SpawnGuard,
};
pub use protocol::{
    ContentBlock, Delivery, FrameOutcome, LiveEvent, ModelInfo, ProtocolState, SessionSnapshot,
    SessionStatus, handshake, interrupt_turn, respond_request, send_message,
};

use crate::types::Harness;
use serde_json::Value;
use std::sync::{Arc, Mutex};

/// Convert a native JSON-RPC or control request ID into a stable map key.
/// Accepts JSON strings and numbers (preserving arbitrary integer precision).
pub fn request_key(id: &Value) -> Result<String, String> {
    if id.is_string() || id.is_number() {
        Ok(id.to_string())
    } else {
        Err("native request ID must be a string or number".into())
    }
}

/// Generate a random 32-hex identifier, optionally formatted as a UUID v4.
pub fn random_id(uuid: bool) -> Result<String, String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| format!("create session ID: {error}"))?;
    if uuid {
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
    }
    let mut text = String::with_capacity(if uuid { 36 } else { 32 });
    for (index, byte) in bytes.iter().enumerate() {
        if uuid && [4, 6, 8, 10].contains(&index) {
            text.push('-');
        }
        use std::fmt::Write;
        let _ = write!(text, "{byte:02x}");
    }
    Ok(text)
}

/// Preserve `id` when it is already a lowercase canonical UUID; otherwise generate a UUID v4.
pub fn message_uuid(id: &str) -> Result<String, String> {
    if id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
    {
        Ok(id.to_owned())
    } else {
        random_id(true)
    }
}

/// Discover selectable models from a live harness process and shut it down cleanly.
pub async fn discover_models(
    options: &LiveLaunchOptions,
    hooks: &ProcessHooks,
) -> Result<Vec<ModelInfo>, String> {
    let process = LiveProcess::start(options, hooks, |_| {})?;
    let cleanup = process.cancel_token().clone().drop_guard();
    let models = async {
        let initialized = process
            .initialize(&options.client_name, &options.client_version)
            .await
            .map_err(|error| error.to_string())?;
        protocol::extract_models(options.harness, &process, &initialized).await
    }
    .await;
    process.close().await;
    cleanup.disarm();
    models
}

/// High-level long-lived two-way session over a single spawned harness process.
pub struct LiveSession {
    process: Arc<LiveProcess>,
    state: Arc<Mutex<ProtocolState>>,
    operation: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for LiveSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveSession")
            .field("harness", &self.process.harness())
            .field("pid", &self.process.pid())
            .finish()
    }
}

impl LiveSession {
    /// Spawn a live harness process, complete its native handshake, and stream frames to `on_frame`.
    pub async fn start(
        options: &LiveLaunchOptions,
        hooks: &ProcessHooks,
        on_frame: impl Fn(Value, FrameOutcome, SessionSnapshot) + Send + Sync + 'static,
    ) -> Result<Arc<Self>, String> {
        let state = Arc::new(Mutex::new(ProtocolState::new(
            options.harness,
            options.resume_id.as_deref().unwrap_or_default(),
            options.model.as_deref().unwrap_or_default(),
        )));
        let callback_state = state.clone();
        let process = LiveProcess::start(options, hooks, move |frame| {
            let (outcome, snapshot) = {
                let mut guard = callback_state.lock().expect("live session state");
                let outcome = guard.apply_frame(&frame);
                let snapshot = guard.snapshot();
                (outcome, snapshot)
            };
            on_frame(frame, outcome, snapshot);
        })?;
        let cleanup = process.cancel_token().clone().drop_guard();
        let init_result = handshake(
            &process,
            &state,
            &options.work_dir,
            options.model.as_deref().unwrap_or_default(),
            options.resume_id.as_deref().unwrap_or_default(),
            &options.client_name,
            &options.client_version,
        )
        .await;
        if let Err(error) = init_result {
            process.close().await;
            cleanup.disarm();
            return Err(error);
        }
        {
            let mut guard = state.lock().expect("live session state");
            if guard.status == SessionStatus::Starting {
                guard.status = SessionStatus::Idle;
            }
        }
        cleanup.disarm();
        Ok(Arc::new(Self {
            process,
            state,
            operation: tokio::sync::Mutex::new(()),
        }))
    }

    pub fn harness(&self) -> Harness {
        self.process.harness()
    }

    pub fn pid(&self) -> i32 {
        self.process.pid()
    }

    pub fn process(&self) -> &Arc<LiveProcess> {
        &self.process
    }

    pub fn snapshot(&self) -> SessionSnapshot {
        self.state.lock().expect("live session state").snapshot()
    }

    /// Send a user prompt (or steer an active turn), returning its delivery status.
    pub async fn send(
        &self,
        command_id: &str,
        model: Option<String>,
        blocks: Vec<ContentBlock>,
    ) -> Result<Delivery, String> {
        let uuid = message_uuid(command_id)?;
        let _guard = self.operation.lock().await;
        send_message(&self.process, &self.state, &uuid, model, blocks).await
    }

    /// Answer a pending approval or dialog request from the harness.
    pub async fn respond(&self, request_id: Value, result: Value) -> Result<(), String> {
        respond_request(&self.process, &self.state, request_id, result).await
    }

    /// Interrupt the currently active turn.
    pub async fn interrupt(&self) -> Result<(), String> {
        interrupt_turn(&self.process, &self.state).await
    }

    /// Wait until the underlying harness process exits, returning its exit diagnostic.
    pub async fn finished(&self) -> String {
        let reason = self.process.finished().await;
        let mut guard = self.state.lock().expect("live session state");
        if guard.status != SessionStatus::Closed {
            guard.status = SessionStatus::Error;
            if guard.error.is_empty() {
                guard.error = reason.clone();
            }
            guard.active = false;
        }
        reason
    }

    /// Close the live session and reap its process group.
    pub async fn close(&self) {
        {
            let mut guard = self.state.lock().expect("live session state");
            guard.status = SessionStatus::Closed;
            guard.active = false;
            guard.pending_requests.clear();
        }
        self.process.close().await;
    }
}
