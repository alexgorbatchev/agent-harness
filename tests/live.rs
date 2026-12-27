#![cfg(unix)]

use agent_harness::{
    ConfigMode, Harness,
    live::{
        ContentBlock, Delivery, LiveEnvironment, LiveFailure, LiveLaunchOptions, LiveSession,
        ProcessHooks, SessionStatus, discover_models, message_uuid, random_id, request_key,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;

const LIVE_PEER: &str = r#"#!/usr/bin/env python3
import json, os, pathlib, signal, sys

peer = pathlib.Path(sys.argv[0]).name
scenario = pathlib.Path("scenario").read_text().strip() if pathlib.Path("scenario").exists() else "normal"
pathlib.Path(peer + "-args.json").write_text(json.dumps(sys.argv[1:]))
pathlib.Path(peer + "-ready").write_text(str(os.getpid()))

if scenario == "ignore-term":
    def on_term(_sig, _frame):
        pathlib.Path(peer + "-term").touch()
    signal.signal(signal.SIGTERM, on_term)

def emit(obj):
    print(json.dumps(obj), flush=True)

turn = 0
waiting = None

for line in sys.stdin:
    msg = json.loads(line)
    with open(peer + "-input.jsonl", "a") as out:
        out.write(json.dumps(msg) + "\n")

    if scenario == "malformed":
        print("{broken", flush=True)
        break
    if scenario == "exit":
        print("native stderr detail", file=sys.stderr, flush=True)
        sys.exit(7)

    if peer == "claude":
        if msg.get("type") == "user":
            if scenario == "unconfirmed":
                continue
            if scenario == "approval":
                waiting = msg
                emit({"type": "control_request", "request_id": "approve", "request": {"subtype": "can_use_tool"}})
                continue
            if scenario == "refused":
                emit({"type": "command_lifecycle", "command_uuid": msg["uuid"], "state": "refused"})
            elif scenario == "queued":
                emit({"type": "command_lifecycle", "command_uuid": msg["uuid"], "state": "queued"})
            elif scenario == "claude-error":
                emit({"type": "result", "is_error": True, "user_message_uuid": msg["uuid"], "result": "rejected"})
            else:
                emit(dict(msg, isReplay=True, session_id="claude-native"))
                emit({"type": "system", "subtype": "session_state_changed", "state": "running"})
                emit({"type": "result", "is_error": False, "result": "ok"})
                emit({"type": "system", "subtype": "session_state_changed", "state": "idle"})
            continue
        if msg.get("type") == "control_response":
            if waiting:
                emit(dict(waiting, isReplay=True, session_id="claude-native"))
                waiting = None
            continue
        req = msg.get("request", {})
        method = req.get("subtype")
        if method == "initialize":
            emit({"type": "system", "subtype": "init", "capabilities": ["interrupt_cancel_queued_v1"]})
            result = {"models": [{"value": "sonnet", "displayName": "Sonnet", "description": "Claude model"}]}
        elif method == "interrupt":
            emit({"type": "system", "subtype": "session_state_changed", "state": "idle"})
            result = {"still_queued": []}
        else:
            result = {}
        resp = {"subtype": "success", "request_id": msg["request_id"], "response": result}
        if scenario == "restore" and method == "initialize":
            resp["pending_permission_requests"] = [{"request_id": "restored", "request": {"subtype": "can_use_tool"}}]
        if scenario == "rpc-error" and method == "set_model":
            resp = {"subtype": "error", "request_id": msg["request_id"], "error": "bad model"}
        emit({"type": "control_response", "response": resp})
        continue

    if peer == "codex":
        method = msg.get("method")
        params = msg.get("params", {})
        if method == "initialized" or method is None:
            continue
        if method == "initialize":
            result = {}
        elif method == "config/read":
            result = {"config": {"model": "" if scenario == "catalog" else "configured-model"}}
        elif method == "model/list":
            result = {"data": [{"model": "catalog-model", "displayName": "Catalog", "description": "Codex", "isDefault": True}], "nextCursor": ""}
            if scenario == "pagination" and not params.get("cursor"):
                result["nextCursor"] = "page-2"
            elif scenario == "cursor-loop":
                result["nextCursor"] = "repeat"
            elif scenario == "invalid-model":
                result["data"] = [{}]
        elif method in ("thread/start", "thread/resume"):
            result = {"thread": {"id": params.get("threadId", "codex-native")}}
        elif method in ("turn/start", "turn/steer"):
            if scenario == "unconfirmed":
                continue
            if method == "turn/steer" and scenario == "steer-race":
                emit({"method": "turn/completed", "params": {"turn": {"id": str(turn), "status": "completed"}}})
                emit({"id": msg["id"], "error": {"code": -32600, "message": "turn completed"}})
                continue
            turn += 1
            emit({"method": "turn/started", "params": {"turn": {"id": str(turn)}}})
            if scenario == "approval":
                emit({"id": 123456789012345678901234567890, "method": "item/commandExecution/requestApproval", "params": {}})
            elif scenario == "turn-fail":
                emit({"method": "turn/completed", "params": {"turn": {"id": str(turn), "status": "failed", "error": {"message": "boom"}}}})
            result = {"turn": {"id": str(turn)}}
        elif method == "turn/interrupt":
            emit({"method": "turn/completed", "params": {"turn": {"id": str(turn), "status": "interrupted"}}})
            result = {}
        else:
            result = {}
        emit({"id": msg["id"], "result": result})
        continue

    if peer == "agy":
        method = msg.get("method")
        params = msg.get("params", {})
        if method is None:
            continue
        if method == "initialize":
            emit({"jsonrpc": "2.0", "id": msg["id"], "result": {
                "protocolVersion": 1,
                "models": [{"modelId": "gemini-4-neon", "name": "Gemini Neon", "description": "Agy"}]
            }})
        elif method in ("session/new", "session/load"):
            sid = params.get("sessionId", "agy-native")
            emit({"jsonrpc": "2.0", "id": msg["id"], "result": {
                "sessionId": sid,
                "models": {"currentModelId": "gemini-4-neon"}
            }})
        elif method == "session/set_model":
            emit({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
        elif method == "session/prompt":
            if scenario == "approval":
                emit({"jsonrpc": "2.0", "id": "perm-1", "method": "session/request_permission", "params": {"tool": "bash"}})
            elif scenario == "turn-fail":
                emit({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32000, "message": "acp failed"}})
            else:
                emit({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": params["sessionId"], "update": {"text": "hi"}}})
                emit({"jsonrpc": "2.0", "id": msg["id"], "result": {"stopReason": "end_turn"}})
        elif method == "session/cancel":
            emit({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": params["sessionId"], "update": {"cancelled": True}}})
        else:
            emit({"jsonrpc": "2.0", "id": msg["id"], "result": {}})

if scenario == "ignore-term":
    while True:
        signal.pause()
"#;

struct LiveFixture {
    dir: TempDir,
    bins: BTreeMap<Harness, PathBuf>,
}

impl LiveFixture {
    fn new(scenario: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("agent-harness-live-test-")
            .tempdir()
            .unwrap();
        fs::write(dir.path().join("scenario"), scenario).unwrap();
        let mut bins = BTreeMap::new();
        for (harness, name) in [
            (Harness::Claude, "claude"),
            (Harness::Codex, "codex"),
            (Harness::Agy, "agy"),
        ] {
            let path = dir.path().join(name);
            fs::write(&path, LIVE_PEER).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            bins.insert(harness, path);
        }
        Self { dir, bins }
    }

    fn options(&self, harness: Harness) -> LiveLaunchOptions {
        let mut opts = LiveLaunchOptions::new(harness, self.dir.path());
        opts.executable = Some(self.bins[&harness].clone());
        opts.call_timeout = Duration::from_secs(5);
        opts.shutdown_grace = Duration::from_millis(300);
        opts
    }

    fn inputs(&self, harness: Harness) -> Vec<Value> {
        let path = self
            .dir
            .path()
            .join(format!("{}-input.jsonl", harness.name()));
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn args(&self, harness: Harness) -> Vec<String> {
        let path = self
            .dir
            .path()
            .join(format!("{}-args.json", harness.name()));
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }
}

#[test]
fn id_and_key_helpers_enforce_invariants() {
    assert_eq!(request_key(&json!("req-1")).unwrap(), "\"req-1\"");
    assert_eq!(
        request_key(&serde_json::from_str::<Value>("123456789012345678901234567890").unwrap())
            .unwrap(),
        "123456789012345678901234567890"
    );
    assert!(request_key(&json!(null)).is_err());
    assert!(request_key(&json!({})).is_err());

    let plain = random_id(false).unwrap();
    assert_eq!(plain.len(), 32);
    let uuid = random_id(true).unwrap();
    assert_eq!(uuid.len(), 36);
    assert_eq!(message_uuid(&uuid).unwrap(), uuid);
    assert_eq!(message_uuid("not-a-uuid").unwrap().len(), 36);

    assert_eq!(
        LiveFailure::Timeout.to_string(),
        "native acknowledgement timed out"
    );
    assert_eq!(LiveFailure::Native("x".into()).to_string(), "x");
    for status in [
        SessionStatus::Starting,
        SessionStatus::Idle,
        SessionStatus::Running,
        SessionStatus::RequiresAction,
        SessionStatus::Error,
        SessionStatus::Closed,
    ] {
        assert!(!status.as_str().is_empty());
    }
    for delivery in [Delivery::Started, Delivery::Queued, Delivery::Unconfirmed] {
        assert!(!delivery.as_str().is_empty());
    }
}

#[tokio::test]
async fn covers_live_error_states_resumes_cancellations_and_unexpected_exit() {
    let fixture = LiveFixture::new("rpc-error");
    let mut opts = fixture.options(Harness::Claude);
    let home = fixture.dir.path().join("home");
    fs::create_dir(&home).unwrap();
    opts.home_dir = Some(home);
    let session = LiveSession::start(&opts, &ProcessHooks::default(), |_, _, _| {})
        .await
        .unwrap();
    assert!(format!("{session:?}").contains("LiveSession"));
    assert_eq!(session.process().harness(), Harness::Claude);
    assert!(session.send("empty", None, vec![]).await.is_err());
    assert!(
        session
            .send(
                "bad-model",
                Some("bad".into()),
                vec![ContentBlock::Text("hi".into())],
            )
            .await
            .is_err()
    );
    assert_eq!(session.snapshot().status, SessionStatus::Idle);
    session.close().await;
    assert!(
        session
            .send("after-close", None, vec![ContentBlock::Text("hi".into())])
            .await
            .is_err()
    );

    let fail_fixture = LiveFixture::new("turn-fail");
    let mut opts = fail_fixture.options(Harness::Codex);
    opts.resume_id = Some("resumed-codex".into());
    opts.model = Some("gpt-5".into());
    let session = LiveSession::start(&opts, &ProcessHooks::default(), |_, _, _| {})
        .await
        .unwrap();
    assert_eq!(session.snapshot().native_session_id, "resumed-codex");
    session
        .send(
            "img-fail",
            None,
            vec![
                ContentBlock::Text("fail".into()),
                ContentBlock::Image {
                    data_url: "data:image/png;base64,AA==".into(),
                    media_type: "image/png".into(),
                    base64_data: "AA==".into(),
                },
            ],
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(session.snapshot().status, SessionStatus::Error);
    assert_eq!(session.snapshot().error, "boom");
    session.process().cancel_token().cancel();
    let reason = session.finished().await;
    assert!(!reason.is_empty());
    session.close().await;

    let mut claude_state = agent_harness::live::ProtocolState::new(Harness::Claude, "", "");
    claude_state.status = SessionStatus::Running;
    let out = claude_state.apply_frame(&json!({
        "type": "control_request",
        "request_id": "r1",
        "request": { "subtype": "can_use_tool" }
    }));
    assert_eq!(out.new_requests.len(), 1);
    assert_eq!(claude_state.status, SessionStatus::RequiresAction);
    let cancel_out = claude_state.apply_frame(&json!({
        "type": "control_cancel_request",
        "request_id": "r1"
    }));
    assert!(cancel_out.request_cancelled);
    assert!(claude_state.pending_requests.is_empty());
    let delta_out = claude_state.apply_frame(&json!({
        "type": "stream_event",
        "event": { "delta": { "type": "text_delta", "text": "hello " } }
    }));
    assert_eq!(
        delta_out.events,
        vec![agent_harness::live::LiveEvent::TextDelta {
            delta: "hello ".into()
        }]
    );
    let msg_out = claude_state.apply_frame(&json!({
        "type": "assistant",
        "message": { "content": [{ "type": "text", "text": "hello world" }] }
    }));
    assert_eq!(
        msg_out.events,
        vec![agent_harness::live::LiveEvent::AssistantMessage {
            text: "hello world".into()
        }]
    );
    let res_out = claude_state.apply_frame(&json!({
        "type": "result",
        "is_error": false,
        "result": "ok",
        "total_cost_usd": 0.12
    }));
    assert_eq!(
        res_out.events,
        vec![agent_harness::live::LiveEvent::TurnCompleted {
            text: Some("ok".into()),
            cost_usd: Some(0.12),
            is_error: false,
            error: None,
        }]
    );
    assert_eq!(claude_state.status, SessionStatus::Idle);

    let mut codex_state = agent_harness::live::ProtocolState::new(Harness::Codex, "", "");
    let codex_delta = codex_state.apply_frame(&json!({
        "method": "item/agentMessage/delta",
        "params": { "delta": "chunk" }
    }));
    assert_eq!(
        codex_delta.events,
        vec![agent_harness::live::LiveEvent::TextDelta {
            delta: "chunk".into()
        }]
    );
    let codex_msg = codex_state.apply_frame(&json!({
        "method": "item/completed",
        "params": { "item": { "type": "agentMessage", "text": "done" } }
    }));
    assert_eq!(
        codex_msg.events,
        vec![agent_harness::live::LiveEvent::AssistantMessage {
            text: "done".into()
        }]
    );

    let mut agy_state = agent_harness::live::ProtocolState::new(Harness::Agy, "", "");
    let agy_delta = agy_state.apply_frame(&json!({
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "agent_message_chunk", "content": { "text": "agy-hi" } } }
    }));
    assert_eq!(
        agy_delta.events,
        vec![agent_harness::live::LiveEvent::TextDelta {
            delta: "agy-hi".into()
        }]
    );

    claude_state.status = SessionStatus::Closed;
    claude_state.apply_frame(
        &json!({ "type": "system", "subtype": "session_state_changed", "state": "running" }),
    );
    assert_eq!(claude_state.status, SessionStatus::Closed);

    let mut codex_state = agent_harness::live::ProtocolState::new(Harness::Codex, "", "");
    codex_state.status = SessionStatus::Running;
    codex_state
        .apply_frame(&json!({ "id": "srv-1", "method": "item/commandExecution/requestApproval" }));
    assert_eq!(codex_state.pending_requests.len(), 1);
    codex_state.apply_frame(
        &json!({ "method": "serverRequest/resolved", "params": { "requestId": "srv-1" } }),
    );
    assert!(codex_state.pending_requests.is_empty());
}

#[tokio::test]
async fn live_sessions_cover_claude_codex_and_agy_lifecycle_approvals_and_interrupts() {
    // 1. Claude: start, send with image, interrupt with cancel_queued, clean mode + budget + settings
    let fixture = LiveFixture::new("normal");
    let cfg = fixture.dir.path().join("claude.json");
    fs::write(&cfg, r#"{"alwaysThinkingEnabled":true}"#).unwrap();
    let mut opts = fixture.options(Harness::Claude);
    opts.config_mode = ConfigMode::Clean;
    opts.config_file = Some(cfg);
    opts.effort = Some("high".into());
    opts.max_budget_usd = Some(1.5);
    opts.resume_id = Some("prev-claude".into());
    let frames = Arc::new(Mutex::new(Vec::<Value>::new()));
    let collected = frames.clone();
    let session = LiveSession::start(&opts, &ProcessHooks::default(), move |frame, _, _| {
        collected.lock().unwrap().push(frame);
    })
    .await
    .unwrap();
    assert_eq!(session.harness(), Harness::Claude);
    assert!(session.pid() > 0);
    let delivery = session
        .send(
            "cmd-1",
            Some("sonnet".into()),
            vec![
                ContentBlock::Text("hello".into()),
                ContentBlock::Image {
                    data_url: "data:image/png;base64,AA==".into(),
                    media_type: "image/png".into(),
                    base64_data: "AA==".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(delivery, Delivery::Started);
    session.interrupt().await.unwrap();
    let args = fixture.args(Harness::Claude);
    assert!(args.contains(&"--resume".to_owned()));
    assert!(args.contains(&"--safe-mode".to_owned()));
    assert!(args.contains(&"--max-budget-usd".to_owned()));
    assert!(args.contains(&"--settings".to_owned()));
    let inputs = fixture.inputs(Harness::Claude);
    assert!(
        inputs.iter().any(
            |v| v["request"]["subtype"] == "interrupt" && v["request"]["cancel_queued"] == true
        )
    );
    session.close().await;
    assert_eq!(session.snapshot().status, SessionStatus::Closed);

    // 2. Codex: catalog default model fallback, steer-race recovery, big-int approval + respond, interrupt, clean mode + TOML
    let fixture = LiveFixture::new("steer-race");
    let toml_cfg = fixture.dir.path().join("codex.toml");
    fs::write(&toml_cfg, "[features]\nplugins = true\n").unwrap();
    let mut opts = fixture.options(Harness::Codex);
    opts.config_mode = ConfigMode::Clean;
    opts.config_file = Some(toml_cfg);
    opts.effort = Some("high".into());
    let session = LiveSession::start(&opts, &ProcessHooks::default(), |_, _, _| {})
        .await
        .unwrap();
    assert_eq!(session.snapshot().native_session_id, "codex-native");
    assert_eq!(
        session
            .send("c1", None, vec![ContentBlock::Text("first".into())])
            .await
            .unwrap(),
        Delivery::Queued
    );
    // Second send triggers turn/steer -> steer-race completes turn 1 -> falls back to turn/start!
    assert_eq!(
        session
            .send("c2", None, vec![ContentBlock::Text("second".into())])
            .await
            .unwrap(),
        Delivery::Queued
    );
    session.interrupt().await.unwrap();
    // Interrupt when idle returns clear error
    assert!(session.interrupt().await.is_err());
    session.close().await;

    // 3. Antigravity ACP: start, resume, send, approval + respond, interrupt, failure
    let fixture = LiveFixture::new("normal");
    let mut opts = fixture.options(Harness::Agy);
    opts.config_mode = ConfigMode::Clean;
    opts.model = Some("gemini-4-neon".into());
    opts.effort = Some("high".into());
    let session = LiveSession::start(&opts, &ProcessHooks::default(), |_, _, _| {})
        .await
        .unwrap();
    assert_eq!(session.snapshot().native_session_id, "agy-native");
    assert!(
        fixture
            .args(Harness::Agy)
            .contains(&"--include-default-customizations=false".to_owned())
    );
    assert_eq!(
        session
            .send(
                "a1",
                None,
                vec![
                    ContentBlock::Text("hi".into()),
                    ContentBlock::Image {
                        data_url: "data:image/png;base64,AA==".into(),
                        media_type: "image/png".into(),
                        base64_data: "AA==".into(),
                    },
                ],
            )
            .await
            .unwrap(),
        Delivery::Started
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(session.snapshot().status, SessionStatus::Idle);
    session.interrupt().await.unwrap();
    session.close().await;

    // Agy resume + approval + turn-fail
    let fail_fixture = LiveFixture::new("turn-fail");
    let mut resume_opts = fail_fixture.options(Harness::Agy);
    resume_opts.resume_id = Some("resumed-agy".into());
    let session = LiveSession::start(&resume_opts, &ProcessHooks::default(), |_, _, _| {})
        .await
        .unwrap();
    assert_eq!(session.snapshot().native_session_id, "resumed-agy");
    session
        .send("a2", None, vec![ContentBlock::Text("fail".into())])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(session.snapshot().status, SessionStatus::Error);
    assert_eq!(session.snapshot().error, "acp failed");
    session.close().await;
}

#[tokio::test]
async fn approvals_restored_requests_and_unconfirmed_timeouts_behave_accurately() {
    // Claude approval flow + invalid non-string request ID rejection
    let fixture = LiveFixture::new("approval");
    let session = LiveSession::start(
        &fixture.options(Harness::Claude),
        &ProcessHooks::default(),
        |_, _, _| {},
    )
    .await
    .unwrap();
    let sender = session.clone();
    let send_task = tokio::spawn(async move {
        sender
            .send("c-appr", None, vec![ContentBlock::Text("run".into())])
            .await
    });
    for _ in 0..50 {
        if session.snapshot().status == SessionStatus::RequiresAction {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        session.snapshot().pending_request_ids,
        vec![json!("approve")]
    );
    assert!(session.respond(json!(123), json!({})).await.is_err());
    assert!(session.respond(json!("missing"), json!({})).await.is_err());
    session
        .respond(json!("approve"), json!({"behavior": "allow"}))
        .await
        .unwrap();
    assert_eq!(send_task.await.unwrap().unwrap(), Delivery::Started);
    session.close().await;

    // Codex big integer request ID preservation
    let fixture = LiveFixture::new("approval");
    let session = LiveSession::start(
        &fixture.options(Harness::Codex),
        &ProcessHooks::default(),
        |_, _, _| {},
    )
    .await
    .unwrap();
    session
        .send("x1", None, vec![ContentBlock::Text("run".into())])
        .await
        .unwrap();
    for _ in 0..50 {
        if !session.snapshot().pending_request_ids.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let big_id: Value = serde_json::from_str("123456789012345678901234567890").unwrap();
    assert_eq!(session.snapshot().pending_request_ids, vec![big_id.clone()]);
    session
        .respond(big_id, json!({"decision": "accept"}))
        .await
        .unwrap();
    assert!(session.snapshot().pending_request_ids.is_empty());
    session.close().await;

    // Agy permission request + respond
    let fixture = LiveFixture::new("approval");
    let session = LiveSession::start(
        &fixture.options(Harness::Agy),
        &ProcessHooks::default(),
        |_, _, _| {},
    )
    .await
    .unwrap();
    session
        .send("a-appr", None, vec![ContentBlock::Text("run".into())])
        .await
        .unwrap();
    for _ in 0..50 {
        if !session.snapshot().pending_request_ids.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        session.snapshot().pending_request_ids,
        vec![json!("perm-1")]
    );
    session
        .respond(json!("perm-1"), json!({"outcome": {"outcome": "selected"}}))
        .await
        .unwrap();
    session.close().await;

    // Unconfirmed timeout on Claude & Codex never resends
    for harness in [Harness::Claude, Harness::Codex] {
        let fixture = LiveFixture::new("unconfirmed");
        let mut opts = fixture.options(harness);
        opts.call_timeout = Duration::from_millis(900);
        let session = LiveSession::start(&opts, &ProcessHooks::default(), |_, _, _| {})
            .await
            .unwrap();
        let delivery = session
            .send("once", None, vec![ContentBlock::Text("once".into())])
            .await
            .unwrap();
        assert_eq!(delivery, Delivery::Unconfirmed);
        session.close().await;
        let sends = fixture
            .inputs(harness)
            .into_iter()
            .filter(|v| v["type"] == "user" || v["method"] == "turn/start")
            .count();
        assert_eq!(sends, 1);
    }

    // Claude queued, refused, claude-error, restore
    for (scenario, expect_err, expected_delivery) in [
        ("queued", false, Some(Delivery::Queued)),
        ("refused", true, None),
        ("claude-error", true, None),
    ] {
        let fixture = LiveFixture::new(scenario);
        let session = LiveSession::start(
            &fixture.options(Harness::Claude),
            &ProcessHooks::default(),
            |_, _, _| {},
        )
        .await
        .unwrap();
        let res = session
            .send("id", None, vec![ContentBlock::Text("hi".into())])
            .await;
        assert_eq!(res.is_err(), expect_err);
        if let Some(expected) = expected_delivery {
            assert_eq!(res.unwrap(), expected);
        }
        session.close().await;
    }
    let fixture = LiveFixture::new("restore");
    let session = LiveSession::start(
        &fixture.options(Harness::Claude),
        &ProcessHooks::default(),
        |_, _, _| {},
    )
    .await
    .unwrap();
    assert_eq!(session.snapshot().status, SessionStatus::RequiresAction);
    assert_eq!(
        session.snapshot().pending_request_ids,
        vec![json!("restored")]
    );
    session.close().await;
}

#[tokio::test]
async fn model_discovery_hooks_shutdown_escalation_and_failures() {
    // Model discovery across all three harnesses + Codex pagination, cursor-loop, invalid-model
    let fixture = LiveFixture::new("pagination");
    let codex_models = discover_models(&fixture.options(Harness::Codex), &ProcessHooks::default())
        .await
        .unwrap();
    assert_eq!(codex_models.len(), 2);
    let claude_models =
        discover_models(&fixture.options(Harness::Claude), &ProcessHooks::default())
            .await
            .unwrap();
    assert_eq!(claude_models[0].id, "sonnet");
    let agy_models = discover_models(&fixture.options(Harness::Agy), &ProcessHooks::default())
        .await
        .unwrap();
    assert_eq!(agy_models[0].id, "gemini-4-neon");

    let loop_fixture = LiveFixture::new("cursor-loop");
    assert!(
        discover_models(
            &loop_fixture.options(Harness::Codex),
            &ProcessHooks::default()
        )
        .await
        .unwrap_err()
        .contains("repeated model cursor")
    );

    let bad_model = LiveFixture::new("invalid-model");
    assert!(
        discover_models(&bad_model.options(Harness::Codex), &ProcessHooks::default())
            .await
            .unwrap_err()
            .contains("no selectable ID")
    );

    // Codex catalog fallback when config/read returns empty model
    let catalog = LiveFixture::new("catalog");
    let session = LiveSession::start(
        &catalog.options(Harness::Codex),
        &ProcessHooks::default(),
        |_, _, _| {},
    )
    .await
    .unwrap();
    assert_eq!(session.snapshot().model, "catalog-model");
    session.close().await;

    // SIGTERM -> SIGKILL escalation + ProcessHooks invocation
    let fixture = LiveFixture::new("ignore-term");
    let prepared = Arc::new(AtomicBool::new(false));
    let spawned = Arc::new(AtomicBool::new(false));
    let signalled = Arc::new(AtomicBool::new(false));
    let p_flag = prepared.clone();
    let s_flag = spawned.clone();
    let sig_flag = signalled.clone();
    let hooks = ProcessHooks {
        prepare_command: Some(Arc::new(move |_| {
            p_flag.store(true, Ordering::SeqCst);
        })),
        on_spawn: Some(Arc::new(move |_| {
            s_flag.store(true, Ordering::SeqCst);
            Box::new(())
        })),
        signal_group: Some(Arc::new(move |pid, sig| {
            sig_flag.store(true, Ordering::SeqCst);
            unsafe {
                libc::kill(-pid, sig);
            }
        })),
    };
    let mut opts = fixture.options(Harness::Codex);
    opts.environment =
        LiveEnvironment::Replace(std::env::vars().collect::<BTreeMap<String, String>>());
    let session = LiveSession::start(&opts, &hooks, |_, _, _| {})
        .await
        .unwrap();
    assert!(prepared.load(Ordering::SeqCst));
    assert!(spawned.load(Ordering::SeqCst));
    session.close().await;
    assert!(signalled.load(Ordering::SeqCst));
    assert!(fixture.dir.path().join("codex-term").exists());

    // Malformed protocol and nonzero exit diagnostics
    let bad_proto = LiveFixture::new("malformed");
    assert!(
        LiveSession::start(
            &bad_proto.options(Harness::Codex),
            &ProcessHooks::default(),
            |_, _, _| {}
        )
        .await
        .unwrap_err()
        .contains("protocol")
    );
    let exiting = LiveFixture::new("exit");
    assert!(
        LiveSession::start(
            &exiting.options(Harness::Codex),
            &ProcessHooks::default(),
            |_, _, _| {}
        )
        .await
        .unwrap_err()
        .contains("native stderr detail")
    );

    // Launch option validation errors
    let mut bad_budget = fixture.options(Harness::Codex);
    bad_budget.max_budget_usd = Some(1.0);
    assert!(
        LiveSession::start(&bad_budget, &ProcessHooks::default(), |_, _, _| {})
            .await
            .is_err()
    );
    let mut bad_resume = fixture.options(Harness::Claude);
    bad_resume.resume_id = Some("-flag".into());
    assert!(
        LiveSession::start(&bad_resume, &ProcessHooks::default(), |_, _, _| {})
            .await
            .is_err()
    );
    let mut bad_effort = fixture.options(Harness::Agy);
    bad_effort.effort = Some("minimal".into());
    assert!(
        LiveSession::start(&bad_effort, &ProcessHooks::default(), |_, _, _| {})
            .await
            .is_err()
    );
}
