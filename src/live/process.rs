use super::request_key;
use crate::{
    invocation,
    types::{ConfigMode, Harness},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ffi::OsString,
    fmt, fs,
    path::PathBuf,
    process::{Command as StdCommand, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::{Mutex as AsyncMutex, oneshot, watch},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// Default timeout for awaiting a native RPC acknowledgement.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Default grace period between `SIGTERM` and `SIGKILL` when shutting down a live process group.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

const MAX_DIAGNOSTIC_BYTES: usize = 16 * 1024;
const MAX_LINE_BYTES: usize = 32 << 20;

/// Guard returned by `ProcessHooks::on_spawn` and held until the child process is reaped.
pub type SpawnGuard = Box<dyn Send + Sync>;

/// Hook configuring a `std::process::Command` right before spawn.
pub type PrepareCommandHook = Arc<dyn Fn(&mut StdCommand) + Send + Sync>;

/// Hook invoked immediately after spawn with the child PID.
pub type OnSpawnHook = Arc<dyn Fn(i32) -> SpawnGuard + Send + Sync>;

/// Hook sending a POSIX signal to the process group leader PID.
pub type SignalGroupHook = Arc<dyn Fn(i32, i32) + Send + Sync>;

/// Optional low-level hooks for callers integrating custom FD hygiene or containment.
#[derive(Default, Clone)]
pub struct ProcessHooks {
    pub prepare_command: Option<PrepareCommandHook>,
    pub on_spawn: Option<OnSpawnHook>,
    pub signal_group: Option<SignalGroupHook>,
}

/// Environment variable strategy for a spawned live harness process.
#[derive(Clone, Debug)]
pub enum LiveEnvironment {
    Inherit { remove: Vec<String> },
    Replace(BTreeMap<String, String>),
}

impl Default for LiveEnvironment {
    fn default() -> Self {
        Self::Inherit { remove: Vec::new() }
    }
}

/// Launch configuration for a long-lived interactive harness process.
#[derive(Clone, Debug)]
pub struct LiveLaunchOptions {
    pub harness: Harness,
    pub work_dir: PathBuf,
    pub executable: Option<PathBuf>,
    pub home_dir: Option<PathBuf>,
    pub config_mode: ConfigMode,
    pub config_file: Option<PathBuf>,
    pub resume_id: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub max_budget_usd: Option<f64>,
    pub replay_user_messages: bool,
    pub client_name: String,
    pub client_version: String,
    pub call_timeout: Duration,
    pub shutdown_grace: Duration,
    pub environment: LiveEnvironment,
    pub cancel: Option<CancellationToken>,
}

impl LiveLaunchOptions {
    pub fn new(harness: Harness, work_dir: impl Into<PathBuf>) -> Self {
        Self {
            harness,
            work_dir: work_dir.into(),
            executable: None,
            home_dir: None,
            config_mode: ConfigMode::Inherit,
            config_file: None,
            resume_id: None,
            model: None,
            effort: None,
            max_budget_usd: None,
            replay_user_messages: true,
            client_name: "agent-harness".into(),
            client_version: env!("CARGO_PKG_VERSION").into(),
            call_timeout: DEFAULT_CALL_TIMEOUT,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            environment: LiveEnvironment::default(),
            cancel: None,
        }
    }
}

/// Failure returned by a live wire-protocol write or RPC exchange.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LiveFailure {
    Native(String),
    Transport(String),
    Timeout,
}

impl fmt::Display for LiveFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native(message) | Self::Transport(message) => f.write_str(message),
            Self::Timeout => f.write_str("native acknowledgement timed out"),
        }
    }
}

impl std::error::Error for LiveFailure {}

pub type LiveReply = Result<Value, LiveFailure>;

/// Managed long-lived native harness process with bidirectional JSON framing.
pub struct LiveProcess {
    harness: Harness,
    pid: i32,
    input: AsyncMutex<Option<ChildStdin>>,
    pending: Mutex<HashMap<String, oneshot::Sender<LiveReply>>>,
    next: AtomicU64,
    call_timeout: Duration,
    cancel: CancellationToken,
    done: watch::Sender<Option<String>>,
    tasks: TaskTracker,
    _workspace: Option<tempfile::TempDir>,
}

impl LiveProcess {
    /// Spawn a live harness process and begin streaming decoded JSON frames to `receive`.
    pub fn start(
        options: &LiveLaunchOptions,
        hooks: &ProcessHooks,
        receive: impl Fn(Value) + Send + Sync + 'static,
    ) -> Result<Arc<Self>, String> {
        let mut workspace: Option<tempfile::TempDir> = None;
        let args = build_live_args(options, &mut workspace)?;
        let executable = options
            .executable
            .clone()
            .unwrap_or_else(|| PathBuf::from(options.harness.name()));
        let mut std_cmd = StdCommand::new(executable);
        match &options.environment {
            LiveEnvironment::Replace(env) => {
                std_cmd.env_clear();
                for (key, value) in env {
                    std_cmd.env(key, value);
                }
            }
            LiveEnvironment::Inherit { remove } => {
                for key in remove {
                    std_cmd.env_remove(key);
                }
            }
        }
        if let Some(home) = &options.home_dir {
            std_cmd.env(options.harness.home_env_var(), home);
        }
        if options.harness == Harness::Claude {
            std_cmd.env("CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS", "1");
        }
        std_cmd.args(&args).current_dir(&options.work_dir);
        if let Some(prepare) = &hooks.prepare_command {
            prepare(&mut std_cmd);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            std_cmd.process_group(0);
        }
        let mut command = Command::from(std_cmd);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|error| format!("start {}: {error}", options.harness))?;
        let pid = i32::try_from(child.id().unwrap_or(0)).unwrap_or(0);
        let direct_child_guard = hooks.on_spawn.as_ref().map(|hook| hook(pid));
        let input = child.stdin.take();
        let output = child.stdout.take().ok_or("piped live stdout")?;
        let mut stderr = child.stderr.take().ok_or("piped live stderr")?;

        let diagnostics = Arc::new(Mutex::new(Vec::<u8>::new()));
        let retained = diagnostics.clone();
        let tasks = TaskTracker::new();
        let stderr_task = tasks.spawn(async move {
            let mut buffer = [0u8; 4096];
            while let Ok(read) = stderr.read(&mut buffer).await {
                if read == 0 {
                    break;
                }
                let mut bytes = retained.lock().expect("live diagnostics");
                bytes.extend_from_slice(&buffer[..read]);
                let keep = bytes.len().saturating_sub(MAX_DIAGNOSTIC_BYTES);
                bytes.drain(..keep);
            }
        });

        let cancel = options
            .cancel
            .as_ref()
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let (done_tx, _) = watch::channel(None);
        let process = Arc::new(Self {
            harness: options.harness,
            pid,
            input: AsyncMutex::new(input),
            pending: Mutex::default(),
            next: AtomicU64::new(0),
            call_timeout: options.call_timeout,
            cancel,
            done: done_tx,
            tasks,
            _workspace: workspace,
        });

        let retired = Arc::new(Mutex::new(false));
        let signal_hook = hooks.signal_group.clone();
        let reader_process = process.clone();
        let reader_retired = retired.clone();
        let reader_signal = signal_hook.clone();
        process.tasks.spawn(async move {
            let mut reader = BufReader::with_capacity(64 << 10, output);
            let mut line = Vec::new();
            let mut failure = None;
            loop {
                line.clear();
                match read_bounded_line(&mut reader, &mut line).await {
                    Ok(false) => break,
                    Ok(true) => {
                        if line.iter().all(u8::is_ascii_whitespace) {
                            continue;
                        }
                        match serde_json::from_slice::<Value>(&line) {
                            Ok(frame) => {
                                receive(frame.clone());
                                reader_process.resolve(frame);
                            }
                            Err(error) => {
                                failure = Some(format!(
                                    "read {} protocol: {error}",
                                    reader_process.harness
                                ));
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
            // Retire the process group while the unreaped leader still reserves its PID.
            {
                let mut guard = reader_retired.lock().expect("live process group");
                send_group_kill(&reader_signal, pid, &mut child);
                *guard = true;
            }
            let _ = stderr_task.await;
            let status = child.wait().await;
            drop(direct_child_guard);
            reader_process.input.lock().await.take();
            let message = failure.unwrap_or_else(|| {
                format!(
                    "{} exited: {:?} ({})",
                    reader_process.harness,
                    status,
                    String::from_utf8_lossy(&diagnostics.lock().expect("live diagnostics"))
                )
            });
            reader_process.done.send_replace(Some(message));
        });

        let watcher_process = process.clone();
        let watcher_retired = retired;
        let shutdown_grace = options.shutdown_grace;
        process.tasks.spawn(async move {
            let mut done = watcher_process.done.subscribe();
            tokio::select! {
                () = watcher_process.cancel.cancelled() => {},
                _ = done.wait_for(Option::is_some) => return,
            }
            {
                let guard = watcher_retired.lock().expect("live process group");
                if !*guard {
                    send_group_term(&signal_hook, pid);
                }
            }
            if tokio::time::timeout(shutdown_grace, done.wait_for(Option::is_some))
                .await
                .is_err()
            {
                let guard = watcher_retired.lock().expect("live process group");
                if !*guard {
                    send_group_signal_only(&signal_hook, pid);
                }
            }
        });

        Ok(process)
    }

    pub const fn harness(&self) -> Harness {
        self.harness
    }

    pub const fn pid(&self) -> i32 {
        self.pid
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Serialize and write one NDJSON frame to the harness's stdin.
    pub async fn write(self: &Arc<Self>, value: Value) -> Result<(), LiveFailure> {
        let mut bytes = serde_json::to_vec(&value)
            .map_err(|error| LiveFailure::Transport(format!("write native protocol: {error}")))?;
        bytes.push(b'\n');
        let write_future = async {
            let mut guard = self.input.lock().await;
            let input = guard
                .as_mut()
                .ok_or_else(|| LiveFailure::Transport("native input is closed".into()))?;
            input.write_all(&bytes).await.map_err(|error| {
                LiveFailure::Transport(format!("write native protocol: {error}"))
            })?;
            input
                .flush()
                .await
                .map_err(|error| LiveFailure::Transport(format!("write native protocol: {error}")))
        };
        tokio::time::timeout(self.call_timeout, write_future)
            .await
            .map_err(|_| LiveFailure::Timeout)?
    }

    /// Reserve the next monotonically increasing native request ID.
    pub fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Perform a request/response RPC exchange on the harness's native protocol.
    pub async fn call(self: &Arc<Self>, method: &str, mut params: Value) -> LiveReply {
        let id = self.next_id();
        let (key, request) = match self.harness {
            Harness::Claude => {
                params["subtype"] = json!(method);
                (
                    json!(id.to_string()).to_string(),
                    json!({
                        "type": "control_request",
                        "request_id": id.to_string(),
                        "request": params,
                    }),
                )
            }
            Harness::Codex => (
                id.to_string(),
                json!({
                    "id": id,
                    "method": method,
                    "params": params,
                }),
            ),
            Harness::Agy => (
                id.to_string(),
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": method,
                    "params": params,
                }),
            ),
        };
        self.exchange(key, request, false).await
    }

    /// Send a streaming Claude user message and await its lifecycle/replay/error settlement.
    pub async fn send_claude_user(
        self: &Arc<Self>,
        session: &str,
        uuid: &str,
        content: Vec<Value>,
    ) -> LiveReply {
        self.exchange(
            format!("user:{uuid}"),
            json!({
                "type": "user",
                "uuid": uuid,
                "session_id": session,
                "message": { "role": "user", "content": content },
                "parent_tool_use_id": null,
            }),
            true,
        )
        .await
    }

    /// Perform the native protocol initialization handshake.
    pub async fn initialize(
        self: &Arc<Self>,
        client_name: &str,
        client_version: &str,
    ) -> LiveReply {
        match self.harness {
            Harness::Claude => self.call("initialize", json!({})).await,
            Harness::Codex => {
                let result = self
                    .call(
                        "initialize",
                        json!({
                            "clientInfo": {
                                "name": client_name,
                                "version": client_version,
                            }
                        }),
                    )
                    .await?;
                self.write(json!({ "method": "initialized" })).await?;
                Ok(result)
            }
            Harness::Agy => {
                self.call(
                    "initialize",
                    json!({
                        "protocolVersion": 1,
                        "clientCapabilities": {},
                        "clientInfo": {
                            "name": client_name,
                            "version": client_version,
                        }
                    }),
                )
                .await
            }
        }
    }

    /// Fetch every page of Codex's `model/list` catalog, rejecting cursor loops.
    pub async fn list_codex_models(self: &Arc<Self>) -> Result<Vec<Value>, String> {
        let mut rows = Vec::new();
        let mut cursor = String::new();
        let mut seen = BTreeSet::new();
        loop {
            let mut params = json!({ "includeHidden": false });
            if !cursor.is_empty() {
                params["cursor"] = json!(cursor);
            }
            let page = self
                .call("model/list", params)
                .await
                .map_err(|error| error.to_string())?;
            rows.extend(page["data"].as_array().cloned().unwrap_or_default());
            cursor = page["nextCursor"].as_str().unwrap_or_default().into();
            if cursor.is_empty() {
                return Ok(rows);
            }
            if !seen.insert(cursor.clone()) {
                return Err("Codex returned a repeated model cursor".into());
            }
        }
    }

    async fn exchange(self: &Arc<Self>, key: String, request: Value, retain: bool) -> LiveReply {
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .expect("live pending")
            .insert(key.clone(), sender);
        let outcome = async {
            self.write(request).await?;
            let mut done = self.done.subscribe();
            tokio::select! {
                reply = receiver => reply.unwrap_or_else(|_| Err(LiveFailure::Transport("native reply closed".into()))),
                status = done.wait_for(Option::is_some) => {
                    Err(LiveFailure::Transport(
                        status.ok().and_then(|value| value.clone()).unwrap_or_default(),
                    ))
                }
            }
        };
        let reply = tokio::time::timeout(self.call_timeout, outcome)
            .await
            .unwrap_or(Err(LiveFailure::Timeout));
        if !retain || !matches!(reply, Err(LiveFailure::Timeout | LiveFailure::Transport(_))) {
            self.pending.lock().expect("live pending").remove(&key);
        }
        reply
    }

    fn resolve(&self, frame: Value) {
        let (key, reply) = match self.harness {
            Harness::Claude => {
                let kind = frame["type"].as_str().unwrap_or_default();
                if kind == "command_lifecycle" {
                    let state = frame["state"].as_str().unwrap_or_default();
                    let reply = match state {
                        "queued" => Ok(json!("queued")),
                        "started" | "completed" => Ok(json!("started")),
                        "refused" | "discarded" | "cancelled" => Err(LiveFailure::Native(format!(
                            "Claude did not run the user message: {state}"
                        ))),
                        _ => return,
                    };
                    (
                        format!(
                            "user:{}",
                            frame["command_uuid"].as_str().unwrap_or_default()
                        ),
                        reply,
                    )
                } else if kind == "user" && frame["isReplay"] == true {
                    (
                        format!("user:{}", frame["uuid"].as_str().unwrap_or_default()),
                        Ok(json!("started")),
                    )
                } else if kind == "result"
                    && frame["is_error"] == true
                    && frame["user_message_uuid"].is_string()
                {
                    (
                        format!(
                            "user:{}",
                            frame["user_message_uuid"].as_str().unwrap_or_default()
                        ),
                        Err(LiveFailure::Native(format!(
                            "Claude rejected the user message: {}",
                            frame["result"]
                        ))),
                    )
                } else if kind == "control_response" {
                    let response = &frame["response"];
                    let key = response["request_id"].to_string();
                    let reply = if response["subtype"] == "error" {
                        Err(LiveFailure::Native(format!(
                            "{} request failed: {}",
                            self.harness, response["error"]
                        )))
                    } else {
                        Ok(response["response"].clone())
                    };
                    (key, reply)
                } else {
                    return;
                }
            }
            Harness::Codex | Harness::Agy => {
                if frame["method"].is_string() {
                    return;
                }
                let Ok(key) = request_key(&frame["id"]) else {
                    return;
                };
                let reply = if frame["error"].is_null() {
                    Ok(frame["result"].clone())
                } else {
                    Err(LiveFailure::Native(format!(
                        "{} request failed: {}",
                        self.harness, frame["error"]
                    )))
                };
                (key, reply)
            }
        };
        if let Some(sender) = self.pending.lock().expect("live pending").remove(&key) {
            let _ = sender.send(reply);
        }
    }

    /// Wait until the underlying process finishes and return its exit message.
    pub async fn finished(&self) -> String {
        let mut done = self.done.subscribe();
        let _ = done.wait_for(Option::is_some).await;
        done.borrow().clone().unwrap_or_default()
    }

    /// Gracefully terminate the process group (`SIGTERM`, then `SIGKILL` after grace) and join tasks.
    pub async fn close(&self) {
        self.cancel.cancel();
        self.finished().await;
        self.tasks.close();
        self.tasks.wait().await;
    }
}

fn build_live_args(
    options: &LiveLaunchOptions,
    workspace: &mut Option<tempfile::TempDir>,
) -> Result<Vec<OsString>, String> {
    if let Some(budget) = options.max_budget_usd {
        if !budget.is_finite() || budget <= 0.0 {
            return Err("--max-budget-usd must be a positive finite number".into());
        }
        if !options.harness.capabilities().max_budget_usd {
            return Err(format!(
                "{} does not support --max-budget-usd",
                options.harness
            ));
        }
    }
    if let Some(resume) = &options.resume_id
        && !resume.is_empty()
        && resume.starts_with('-')
    {
        return Err("--session-id must not start with '-'".into());
    }
    match options.harness {
        Harness::Claude => build_claude_live_args(options, workspace),
        Harness::Codex => build_codex_live_args(options),
        Harness::Agy => build_agy_live_args(options),
    }
}

fn build_claude_live_args(
    options: &LiveLaunchOptions,
    workspace: &mut Option<tempfile::TempDir>,
) -> Result<Vec<OsString>, String> {
    let mut args = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--permission-prompt-tool=stdio",
    ]
    .map(OsString::from)
    .to_vec();
    if options.replay_user_messages {
        args.push("--replay-user-messages".into());
    }
    if let Some(resume) = options.resume_id.as_deref().filter(|id| !id.is_empty()) {
        args.extend(["--resume".into(), resume.into()]);
    }
    if options.config_mode == ConfigMode::Clean {
        args.extend(["--safe-mode".into(), "--setting-sources".into(), "".into()]);
    }
    if let Some(effort) = options.effort.as_deref().filter(|value| !value.is_empty()) {
        if !Harness::Claude
            .capabilities()
            .effort_levels
            .contains(&effort)
        {
            return Err("Claude effort must be low, medium, high, xhigh, or max".into());
        }
        args.extend(["--effort".into(), effort.into()]);
    }
    if let Some(budget) = options.max_budget_usd {
        args.extend([
            "--max-budget-usd".into(),
            invocation::format_budget_usd(budget).into(),
        ]);
    }
    if let Some(config_path) = &options.config_file {
        let Ok(raw) = fs::read_to_string(config_path) else {
            return Err("Cannot read harness configuration file".to_owned());
        };
        let Ok(map) = serde_json::from_str::<Map<String, Value>>(&raw) else {
            return Err("Claude configuration must be a JSON object".to_owned());
        };
        if !map.is_empty() {
            let Ok(dir) = tempfile::Builder::new()
                .prefix("agent-harness-live-")
                .tempdir()
            else {
                return Err("Cannot create live settings workspace".to_owned());
            };
            if let Err(error) =
                invocation::stage_settings(Harness::Claude, map, dir.path(), &mut args)
            {
                return Err(error.message.into_owned());
            }
            *workspace = Some(dir);
        }
    }
    Ok(args)
}

fn build_codex_live_args(options: &LiveLaunchOptions) -> Result<Vec<OsString>, String> {
    let mut args = vec![OsString::from("app-server")];
    if let Some(config_path) = &options.config_file {
        let Ok(raw) = fs::read_to_string(config_path) else {
            return Err("Cannot read harness configuration file".to_owned());
        };
        let Ok(table) = toml::from_str::<toml::Table>(&raw) else {
            return Err("Codex configuration must be valid TOML".to_owned());
        };
        for (key, value) in table {
            if let Err(error) = invocation::push_override(&mut args, &key, value) {
                return Err(error.message.into_owned());
            }
        }
    }
    if options.config_mode == ConfigMode::Clean {
        args.extend(
            [
                "-c",
                "project_doc_max_bytes=0",
                "-c",
                "skills.include_instructions=false",
                "-c",
                "features.skip_host_skill_discovery=true",
                "-c",
                "features.plugins=false",
                "-c",
                "features.hooks=false",
                "-c",
                "features.memories=false",
            ]
            .map(OsString::from),
        );
        if let Some(work_dir) = options.work_dir.to_str() {
            let project = toml::Value::Table(toml::Table::from_iter([(
                "trust_level".into(),
                toml::Value::String("untrusted".into()),
            )]));
            if let Err(error) = invocation::push_override(
                &mut args,
                "projects",
                toml::Value::Table(toml::Table::from_iter([(work_dir.into(), project)])),
            ) {
                return Err(error.message.into_owned());
            }
        }
    }
    if let Some(effort) = options.effort.as_deref().filter(|value| !value.is_empty()) {
        if !Harness::Codex
            .capabilities()
            .effort_levels
            .contains(&effort)
        {
            return Err("Codex effort must be none, minimal, low, medium, high, or xhigh".into());
        }
        if let Err(error) = invocation::push_override(
            &mut args,
            "model_reasoning_effort",
            toml::Value::String(effort.into()),
        ) {
            return Err(error.message.into_owned());
        }
    }
    Ok(args)
}

fn build_agy_live_args(options: &LiveLaunchOptions) -> Result<Vec<OsString>, String> {
    let mut args = vec![OsString::from("acp")];
    if options.config_mode == ConfigMode::Clean {
        args.push("--include-default-customizations=false".into());
    }
    if let Some(effort) = options.effort.as_deref().filter(|value| !value.is_empty())
        && !Harness::Agy.capabilities().effort_levels.contains(&effort)
    {
        return Err("Antigravity effort must be low, medium, high, xhigh, or max".into());
    }
    Ok(args)
}

async fn read_bounded_line(
    reader: &mut BufReader<tokio::process::ChildStdout>,
    line: &mut Vec<u8>,
) -> Result<bool, String> {
    loop {
        let chunk = reader
            .fill_buf()
            .await
            .map_err(|error| format!("read live stdout: {error}"))?;
        let end = chunk.iter().position(|&byte| byte == b'\n');
        let take = end.unwrap_or(chunk.len());
        if line.len() + take > MAX_LINE_BYTES {
            return Err("native live record exceeds 32 MiB".into());
        }
        if end.is_none() && chunk.is_empty() && line.is_empty() {
            return Ok(false);
        }
        let eof = chunk.is_empty();
        line.extend_from_slice(&chunk[..take]);
        reader.consume(take + usize::from(end.is_some()));
        if end.is_some() || eof {
            return Ok(true);
        }
    }
}

#[cfg(unix)]
fn send_group_term(hook: &Option<SignalGroupHook>, pid: i32) {
    if let Some(send) = hook {
        send(pid, libc::SIGTERM);
    } else if pid > 0 {
        // Safety: negative PID targets the child process group created by `process_group(0)`.
        unsafe {
            libc::kill(-pid, libc::SIGTERM);
        }
    }
}

#[cfg(not(unix))]
fn send_group_term(_hook: &Option<SignalGroupHook>, _pid: i32) {}

#[cfg(unix)]
fn send_group_signal_only(hook: &Option<SignalGroupHook>, pid: i32) {
    if let Some(send) = hook {
        send(pid, libc::SIGKILL);
    } else if pid > 0 {
        // Safety: negative PID targets the child process group created by `process_group(0)`.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn send_group_signal_only(_hook: &Option<SignalGroupHook>, _pid: i32) {}

fn send_group_kill(hook: &Option<SignalGroupHook>, pid: i32, child: &mut tokio::process::Child) {
    #[cfg(unix)]
    {
        let _ = child;
        send_group_signal_only(hook, pid);
    }
    #[cfg(not(unix))]
    {
        let _ = (hook, pid);
        let _ = child.start_kill();
    }
}
