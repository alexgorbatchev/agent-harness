use super::{LiveFailure, LiveProcess, request_key};
use crate::types::Harness;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};

/// Selectable native model returned by live harness discovery.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ModelInfo {
    pub id: String,
    pub label: String,
    pub description: String,
}

/// Authoritative lifecycle status of a live session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    #[default]
    Starting,
    Idle,
    Running,
    RequiresAction,
    Error,
    Closed,
}

impl SessionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Running => "running",
            Self::RequiresAction => "requires_action",
            Self::Error => "error",
            Self::Closed => "closed",
        }
    }
}

/// Delivery receipt returned when sending a prompt into a live session.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Started,
    Queued,
    Unconfirmed,
}

impl Delivery {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Queued => "queued",
            Self::Unconfirmed => "unconfirmed",
        }
    }
}

/// One user message content block sent to a live session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ContentBlock {
    Text(String),
    Image {
        data_url: String,
        media_type: String,
        base64_data: String,
    },
}

/// Point-in-time snapshot of a live session's protocol state.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SessionSnapshot {
    pub harness: Harness,
    pub status: SessionStatus,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub native_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub active: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub model: String,
    pub pending_request_ids: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

/// Normalized event extracted from a live harness protocol frame.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LiveEvent {
    TextDelta {
        delta: String,
    },
    AssistantMessage {
        text: String,
    },
    TurnStarted {
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    TurnCompleted {
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cost_usd: Option<f64>,
        is_error: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

/// Side-effect summary produced by feeding one raw native frame into `ProtocolState`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FrameOutcome {
    pub previous_session_id: Option<String>,
    pub current_session_id: Option<String>,
    pub request_cancelled: bool,
    pub new_requests: Vec<(Value, String)>,
    pub events: Vec<LiveEvent>,
}

/// Stateful protocol tracker shared across Claude `stream-json`, Codex `app-server`, and Agy ACP.
#[derive(Clone, Debug)]
pub struct ProtocolState {
    pub harness: Harness,
    pub native_session_id: String,
    pub status: SessionStatus,
    pub error: String,
    pub active: bool,
    pub turn_id: String,
    pub model: String,
    pub configured_model: String,
    pub capabilities: Vec<String>,
    pub state_events: bool,
    pub pending_requests: BTreeMap<String, Value>,
    acp_prompt_request_key: Option<String>,
}

impl ProtocolState {
    pub fn new(harness: Harness, resume_id: &str, model: &str) -> Self {
        Self {
            harness,
            native_session_id: resume_id.to_owned(),
            status: SessionStatus::Starting,
            error: String::new(),
            active: false,
            turn_id: String::new(),
            model: model.to_owned(),
            configured_model: String::new(),
            capabilities: Vec::new(),
            state_events: false,
            pending_requests: BTreeMap::new(),
            acp_prompt_request_key: None,
        }
    }

    pub fn snapshot(&self) -> SessionSnapshot {
        SessionSnapshot {
            harness: self.harness,
            status: self.status,
            native_session_id: self.native_session_id.clone(),
            error: self.error.clone(),
            active: self.active,
            model: if !self.model.is_empty() {
                self.model.clone()
            } else {
                self.configured_model.clone()
            },
            pending_request_ids: self.pending_requests.values().cloned().collect(),
            capabilities: self.capabilities.clone(),
        }
    }

    /// Update protocol state from one raw native frame received from the harness.
    pub fn apply_frame(&mut self, frame: &Value) -> FrameOutcome {
        let mut outcome = FrameOutcome::default();
        let observed_session = frame["session_id"]
            .as_str()
            .or_else(|| frame["params"]["sessionId"].as_str())
            .filter(|id| !id.is_empty());
        if let Some(id) = observed_session
            && self.native_session_id != id
        {
            outcome.previous_session_id =
                (!self.native_session_id.is_empty()).then(|| self.native_session_id.clone());
            self.native_session_id = id.to_owned();
            outcome.current_session_id = Some(self.native_session_id.clone());
        }
        if self.status == SessionStatus::Closed {
            return outcome;
        }
        match self.harness {
            Harness::Claude => self.apply_claude_frame(frame, &mut outcome),
            Harness::Codex => self.apply_codex_frame(frame, &mut outcome),
            Harness::Agy => self.apply_agy_frame(frame, &mut outcome),
        }
        if !self.pending_requests.is_empty() && self.status != SessionStatus::Error {
            self.status = SessionStatus::RequiresAction;
        }
        outcome
    }

    fn apply_claude_frame(&mut self, frame: &Value, outcome: &mut FrameOutcome) {
        let kind = frame["type"].as_str().unwrap_or_default();
        if kind == "control_request"
            && let Some(id) = frame["request_id"].as_str()
        {
            let value = json!(id);
            let key = value.to_string();
            if self.pending_requests.insert(key, value.clone()).is_none() {
                let subtype = frame["request"]["subtype"]
                    .as_str()
                    .unwrap_or("control_request")
                    .to_owned();
                outcome.new_requests.push((value, subtype));
            }
        }
        if kind == "control_cancel_request" {
            self.pending_requests
                .remove(&frame["request_id"].to_string());
            outcome.request_cancelled = true;
        }
        if kind == "control_response" {
            for field in [
                "pending_permission_requests",
                "pending_user_dialog_requests",
            ] {
                if let Some(requests) = frame["response"][field].as_array() {
                    for request in requests {
                        if let Some(id) = request["request_id"].as_str() {
                            let value = json!(id);
                            let key = value.to_string();
                            if self.pending_requests.insert(key, value.clone()).is_none() {
                                let subtype = request["request"]["subtype"]
                                    .as_str()
                                    .unwrap_or(field)
                                    .to_owned();
                                outcome.new_requests.push((value, subtype));
                            }
                        }
                    }
                }
            }
        }
        if kind == "system" && frame["subtype"] == "init" {
            self.capabilities = frame["capabilities"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|value| value.as_str().map(str::to_owned))
                .collect();
        }
        if kind == "stream_event"
            && frame["event"]["delta"]["type"] == "text_delta"
            && let Some(delta) = frame["event"]["delta"]["text"].as_str()
            && !delta.is_empty()
        {
            outcome.events.push(LiveEvent::TextDelta {
                delta: delta.to_owned(),
            });
        }
        if kind == "assistant"
            && let Some(blocks) = frame["message"]["content"].as_array()
        {
            let text: String = blocks
                .iter()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .collect();
            if !text.is_empty() {
                outcome.events.push(LiveEvent::AssistantMessage { text });
            }
        }
        if kind == "result" {
            if !self.state_events {
                self.status = SessionStatus::Idle;
                self.turn_id.clear();
                self.active = false;
            }
            let is_error = frame["is_error"] == true;
            let text = (!is_error)
                .then(|| frame["result"].as_str().map(str::to_owned))
                .flatten();
            let error = if is_error {
                let message = frame["result"]
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .unwrap_or("Native Claude turn failed")
                    .to_owned();
                self.status = SessionStatus::Error;
                self.error = message.clone();
                Some(message)
            } else {
                None
            };
            outcome.events.push(LiveEvent::TurnCompleted {
                text,
                cost_usd: frame["total_cost_usd"].as_f64(),
                is_error,
                error,
            });
        }
        if kind == "system"
            && frame["subtype"] == "session_state_changed"
            && let Some(status) = frame["state"].as_str()
        {
            let parsed = match status {
                "idle" => Some(SessionStatus::Idle),
                "running" => Some(SessionStatus::Running),
                "requires_action" => Some(SessionStatus::RequiresAction),
                _ => None,
            };
            if let Some(parsed) = parsed {
                self.state_events = true;
                self.active = parsed != SessionStatus::Idle;
                if parsed != SessionStatus::Idle || self.status != SessionStatus::Error {
                    self.status = parsed;
                }
            }
        }
    }

    fn apply_codex_frame(&mut self, frame: &Value, outcome: &mut FrameOutcome) {
        let method = frame["method"].as_str().unwrap_or_default();
        if !method.is_empty()
            && let Ok(key) = request_key(&frame["id"])
        {
            let id = frame["id"].clone();
            if self.pending_requests.insert(key, id.clone()).is_none() {
                outcome.new_requests.push((id, method.to_owned()));
            }
        }
        if method == "serverRequest/resolved"
            && let Ok(key) = request_key(&frame["params"]["requestId"])
        {
            self.pending_requests.remove(&key);
        }
        if method == "turn/started" {
            self.turn_id = frame["params"]["turn"]["id"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            self.status = SessionStatus::Running;
            self.error.clear();
            self.active = true;
            outcome.events.push(LiveEvent::TurnStarted {
                turn_id: (!self.turn_id.is_empty()).then(|| self.turn_id.clone()),
            });
        }
        if method == "item/agentMessage/delta"
            && let Some(delta) = frame["params"]["delta"].as_str()
            && !delta.is_empty()
        {
            outcome.events.push(LiveEvent::TextDelta {
                delta: delta.to_owned(),
            });
        }
        if method == "item/completed"
            && frame["params"]["item"]["type"] == "agentMessage"
            && let Some(text) = frame["params"]["item"]["text"].as_str()
            && !text.is_empty()
        {
            outcome.events.push(LiveEvent::AssistantMessage {
                text: text.to_owned(),
            });
        }
        if method == "turn/completed" {
            self.status = SessionStatus::Idle;
            self.turn_id.clear();
            self.active = false;
            let is_error = frame["params"]["turn"]["status"] == "failed";
            let error = if is_error {
                let message = frame["params"]["turn"]["error"]["message"]
                    .as_str()
                    .filter(|message| !message.is_empty())
                    .unwrap_or("Native Codex turn failed")
                    .to_owned();
                self.status = SessionStatus::Error;
                self.error = message.clone();
                Some(message)
            } else {
                None
            };
            outcome.events.push(LiveEvent::TurnCompleted {
                text: None,
                cost_usd: None,
                is_error,
                error,
            });
        }
    }

    fn apply_agy_frame(&mut self, frame: &Value, outcome: &mut FrameOutcome) {
        let method = frame["method"].as_str().unwrap_or_default();
        if !method.is_empty()
            && let Ok(key) = request_key(&frame["id"])
        {
            let id = frame["id"].clone();
            if self.pending_requests.insert(key, id.clone()).is_none() {
                outcome.new_requests.push((id, method.to_owned()));
            }
        }
        if method == "session/update"
            && frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
            && let Some(delta) = frame["params"]["update"]["content"]["text"].as_str()
            && !delta.is_empty()
        {
            outcome.events.push(LiveEvent::TextDelta {
                delta: delta.to_owned(),
            });
        }
        if method.is_empty()
            && let Some(expected_key) = self.acp_prompt_request_key.as_deref()
            && let Ok(key) = request_key(&frame["id"])
            && key == expected_key
        {
            self.acp_prompt_request_key = None;
            self.active = false;
            let is_error = !frame["error"].is_null();
            let error = if is_error {
                let message = frame["error"]["message"]
                    .as_str()
                    .filter(|message| !message.is_empty())
                    .unwrap_or("Native Antigravity turn failed")
                    .to_owned();
                self.status = SessionStatus::Error;
                self.error = message.clone();
                Some(message)
            } else {
                self.status = SessionStatus::Idle;
                None
            };
            outcome.events.push(LiveEvent::TurnCompleted {
                text: None,
                cost_usd: None,
                is_error,
                error,
            });
        }
    }
}

/// Extract normalized model catalog entries from a freshly initialized live process.
pub(super) async fn extract_models(
    harness: Harness,
    process: &Arc<LiveProcess>,
    initialized: &Value,
) -> Result<Vec<ModelInfo>, String> {
    let rows = match harness {
        Harness::Claude => initialized["models"]
            .as_array()
            .cloned()
            .unwrap_or_default(),
        Harness::Codex => process.list_codex_models().await?,
        Harness::Agy => initialized["models"]
            .as_array()
            .or_else(|| initialized["agentCapabilities"]["models"].as_array())
            .cloned()
            .unwrap_or_default(),
    };
    rows.into_iter()
        .map(|row| {
            let id_field = match harness {
                Harness::Claude => "value",
                Harness::Codex => "model",
                Harness::Agy => {
                    if row["modelId"].is_string() {
                        "modelId"
                    } else if row["id"].is_string() {
                        "id"
                    } else {
                        "model"
                    }
                }
            };
            let id = row[id_field]
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "native model has no selectable ID".to_owned())?;
            let label = row["displayName"]
                .as_str()
                .or_else(|| row["name"].as_str())
                .unwrap_or_default()
                .to_owned();
            let description = row["description"].as_str().unwrap_or_default().to_owned();
            Ok(ModelInfo {
                id: id.to_owned(),
                label,
                description,
            })
        })
        .collect()
}

/// Run the native initialization and thread/session creation or resume handshake.
pub async fn handshake(
    process: &Arc<LiveProcess>,
    state: &Mutex<ProtocolState>,
    work_dir: &Path,
    requested_model: &str,
    resume_id: &str,
    client_name: &str,
    client_version: &str,
) -> Result<(), String> {
    if let Err(error) = process.initialize(client_name, client_version).await {
        return Err(error.to_string());
    }
    match process.harness() {
        Harness::Claude => Ok(()),
        Harness::Codex => {
            let config = match process
                .call(
                    "config/read",
                    json!({ "cwd": work_dir, "includeLayers": false }),
                )
                .await
            {
                Ok(value) => value,
                Err(error) => return Err(error.to_string()),
            };
            let mut configured = config["config"]["model"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if configured.is_empty() {
                configured = process
                    .list_codex_models()
                    .await?
                    .iter()
                    .find(|row| row["isDefault"] == true)
                    .and_then(|row| row["model"].as_str())
                    .unwrap_or_default()
                    .to_owned();
            }
            if configured.is_empty() {
                return Err("Codex returned no configured or catalog default model".into());
            }
            state.lock().expect("live session state").configured_model = configured;
            let mut params = json!({ "cwd": work_dir });
            if !requested_model.is_empty() {
                params["model"] = json!(requested_model);
            }
            let method = if resume_id.is_empty() {
                "thread/start"
            } else {
                params["threadId"] = json!(resume_id);
                "thread/resume"
            };
            let result = match process.call(method, params).await {
                Ok(value) => value,
                Err(error) => return Err(error.to_string()),
            };
            let Some(native) = result["thread"]["id"].as_str().filter(|id| !id.is_empty()) else {
                return Err("Codex returned no thread ID".into());
            };
            state.lock().expect("live session state").native_session_id = native.to_owned();
            Ok(())
        }
        Harness::Agy => {
            let (method, params) = if resume_id.is_empty() {
                ("session/new", json!({ "cwd": work_dir, "mcpServers": [] }))
            } else {
                (
                    "session/load",
                    json!({ "sessionId": resume_id, "cwd": work_dir, "mcpServers": [] }),
                )
            };
            let result = match process.call(method, params).await {
                Ok(value) => value,
                Err(error) => return Err(error.to_string()),
            };
            let Some(native) = result["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .or_else(|| (!resume_id.is_empty()).then_some(resume_id))
            else {
                return Err("Antigravity returned no session ID".into());
            };
            {
                let mut guard = state.lock().expect("live session state");
                guard.native_session_id = native.to_owned();
                if let Some(current) = result["models"]["currentModelId"]
                    .as_str()
                    .filter(|value| !value.is_empty())
                {
                    guard.configured_model = current.to_owned();
                }
            }
            if !requested_model.is_empty() {
                let _ = process
                    .call(
                        "session/set_model",
                        json!({ "sessionId": native, "modelId": requested_model }),
                    )
                    .await;
            }
            Ok(())
        }
    }
}

/// Dispatch one user message (or mid-turn steer) into a live session.
pub async fn send_message(
    process: &Arc<LiveProcess>,
    state: &Mutex<ProtocolState>,
    uuid: &str,
    model_override: Option<String>,
    blocks: Vec<ContentBlock>,
) -> Result<Delivery, String> {
    if blocks.is_empty() {
        return Err("message is empty".into());
    }
    let (harness, native_session_id, model, was_active, turn_id) = {
        let mut guard = state.lock().expect("live session state");
        if matches!(
            guard.status,
            SessionStatus::Closed | SessionStatus::Starting
        ) {
            return Err(format!("chat session is {}", guard.status.as_str()));
        }
        if let Some(model) = model_override {
            guard.model = model;
        }
        let model = if guard.model.is_empty() && guard.harness == Harness::Codex {
            guard.configured_model.clone()
        } else {
            guard.model.clone()
        };
        let previous = (
            guard.harness,
            guard.native_session_id.clone(),
            model,
            guard.active,
            guard.turn_id.clone(),
        );
        if guard.pending_requests.is_empty() {
            guard.status = SessionStatus::Running;
        }
        guard.error.clear();
        guard.active = true;
        previous
    };

    let result = match harness {
        Harness::Codex => {
            let content: Vec<Value> = blocks
                .into_iter()
                .map(|block| match block {
                    ContentBlock::Text(text) => json!({ "type": "text", "text": text }),
                    ContentBlock::Image { data_url, .. } => {
                        json!({ "type": "image", "url": data_url })
                    }
                })
                .collect();
            let mut params = json!({
                "threadId": native_session_id,
                "input": content,
                "clientUserMessageId": uuid,
            });
            let mut reply = if turn_id.is_empty() {
                params["model"] = json!(model);
                process.call("turn/start", params.clone()).await
            } else {
                params["expectedTurnId"] = json!(turn_id);
                process.call("turn/steer", params.clone()).await
            };
            if matches!(reply, Err(LiveFailure::Native(_))) && !turn_id.is_empty() {
                let completed = {
                    let guard = state.lock().expect("live session state");
                    !guard.active
                        && guard.turn_id.is_empty()
                        && matches!(guard.status, SessionStatus::Idle | SessionStatus::Error)
                };
                if completed {
                    params
                        .as_object_mut()
                        .expect("turn params object")
                        .remove("expectedTurnId");
                    params["model"] = json!(model);
                    reply = process.call("turn/start", params).await;
                }
            }
            match reply {
                Ok(_) => Ok(Delivery::Queued),
                Err(LiveFailure::Timeout) => Ok(Delivery::Unconfirmed),
                Err(error) => Err(error.to_string()),
            }
        }
        Harness::Claude => {
            let content: Vec<Value> = blocks
                .into_iter()
                .map(|block| match block {
                    ContentBlock::Text(text) => json!({ "type": "text", "text": text }),
                    ContentBlock::Image {
                        media_type,
                        base64_data,
                        ..
                    } => json!({
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": base64_data,
                        }
                    }),
                })
                .collect();
            let set_result = if !was_active {
                process
                    .call(
                        "set_model",
                        json!({
                            "model": if model.is_empty() { Value::Null } else { json!(model) }
                        }),
                    )
                    .await
                    .map(|_| ())
            } else {
                Ok(())
            };
            match set_result {
                Err(error) => Err(error.to_string()),
                Ok(()) => match process
                    .send_claude_user(&native_session_id, uuid, content)
                    .await
                {
                    Ok(value) => Ok(match value.as_str() {
                        Some("queued") => Delivery::Queued,
                        _ => Delivery::Started,
                    }),
                    Err(LiveFailure::Timeout | LiveFailure::Transport(_)) => {
                        Ok(Delivery::Unconfirmed)
                    }
                    Err(error) => Err(error.to_string()),
                },
            }
        }
        Harness::Agy => {
            let prompt: Vec<Value> = blocks
                .into_iter()
                .map(|block| match block {
                    ContentBlock::Text(text) => json!({ "type": "text", "text": text }),
                    ContentBlock::Image {
                        media_type,
                        base64_data,
                        ..
                    } => json!({
                        "type": "image",
                        "mimeType": media_type,
                        "data": base64_data,
                    }),
                })
                .collect();
            let id = process.next_id();
            {
                let mut guard = state.lock().expect("live session state");
                guard.acp_prompt_request_key = Some(id.to_string());
            }
            let request = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "session/prompt",
                "params": {
                    "sessionId": native_session_id,
                    "prompt": prompt,
                }
            });
            match process.write(request).await {
                Ok(()) => Ok(Delivery::Started),
                Err(LiveFailure::Timeout) => Ok(Delivery::Unconfirmed),
                Err(error) => {
                    state
                        .lock()
                        .expect("live session state")
                        .acp_prompt_request_key = None;
                    Err(error.to_string())
                }
            }
        }
    };

    if result.is_err() && !was_active {
        let mut guard = state.lock().expect("live session state");
        if guard.status == SessionStatus::Running {
            guard.status = SessionStatus::Idle;
        }
        guard.active = false;
    }
    result
}

/// Answer one pending native approval or dialog request.
pub async fn respond_request(
    process: &Arc<LiveProcess>,
    state: &Mutex<ProtocolState>,
    request_id: Value,
    result: Value,
) -> Result<(), String> {
    let key = request_key(&request_id)?;
    let frame = {
        let mut guard = state.lock().expect("live session state");
        if guard.harness == Harness::Claude && !request_id.is_string() {
            return Err("Claude request ID must be a string".into());
        }
        let native_id = guard
            .pending_requests
            .remove(&key)
            .ok_or("native request is not pending")?;
        if guard.pending_requests.is_empty() && guard.status != SessionStatus::Error {
            guard.status = if guard.active {
                SessionStatus::Running
            } else {
                SessionStatus::Idle
            };
        }
        match guard.harness {
            Harness::Codex => json!({ "id": native_id, "result": result }),
            Harness::Claude => json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": native_id,
                    "response": result,
                }
            }),
            Harness::Agy => json!({
                "jsonrpc": "2.0",
                "id": native_id,
                "result": result,
            }),
        }
    };
    match process.write(frame).await {
        Ok(()) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// Interrupt the active turn on a live session.
pub async fn interrupt_turn(
    process: &Arc<LiveProcess>,
    state: &Mutex<ProtocolState>,
) -> Result<(), String> {
    let (harness, native_session_id, turn_id, cancel_queued) = {
        let guard = state.lock().expect("live session state");
        (
            guard.harness,
            guard.native_session_id.clone(),
            guard.turn_id.clone(),
            guard
                .capabilities
                .iter()
                .any(|cap| cap == "interrupt_cancel_queued_v1"),
        )
    };
    let reply = match harness {
        Harness::Claude => {
            let params = if cancel_queued {
                json!({ "cancel_queued": true })
            } else {
                json!({})
            };
            process.call("interrupt", params).await.map(|_| ())
        }
        Harness::Codex => {
            if turn_id.is_empty() {
                return Err("no native turn is running".into());
            }
            process
                .call(
                    "turn/interrupt",
                    json!({ "threadId": native_session_id, "turnId": turn_id }),
                )
                .await
                .map(|_| ())
        }
        Harness::Agy => {
            process
                .write(json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "sessionId": native_session_id }
                }))
                .await
        }
    };
    match reply {
        Ok(()) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}
