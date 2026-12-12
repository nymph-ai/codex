//! Cross-version imports and moves back onto an archived copy.

use std::path::Path;
use std::sync::Arc;

use codex_protocol::ThreadId;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::UserMessageEvent;
use codex_rollout::RolloutImageMode;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutRecorder;
use pretty_assertions::assert_eq;
use tempfile::TempDir;

use super::super::LocalThreadStore;
use super::super::test_support::test_config;
use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::CreateThreadParams;
use crate::ExportThreadArchiveParams;
use crate::ImportThreadArchiveParams;
use crate::ReadThreadParams;
use crate::ResumeThreadParams;
use crate::ThreadPersistenceMetadata;
use crate::ThreadStore;
use crate::ThreadStoreError;

/// A thread archive written by the previous fork release, `codex 0.172.0`
/// (fork commit 045b7790, operator package fabric-v0.172.0-045b7790-6ced82f3):
/// one real turn against a mock Responses endpoint, then a goal and an
/// attachment, exported with `thread/export { archiveSource: true }`.
const ARCHIVE_0_172_0: &[u8] = include_bytes!("testdata/thread-0.172.0.codex-thread.zst");
const ARCHIVE_0_172_0_THREAD: &str = "01a268e3-9aa3-7711-b24f-3b2598d32c27";
const ARCHIVE_0_172_0_LINES: usize = 20;

struct Home {
    _dir: TempDir,
    path: std::path::PathBuf,
    store: Arc<LocalThreadStore>,
    state: codex_rollout::StateDbHandle,
}

async fn home() -> Home {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().to_path_buf();
    let config = test_config(&path);
    let state = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("state db should initialize");
    let store = Arc::new(LocalThreadStore::new(config, Some(state.clone())));
    Home {
        _dir: dir,
        path,
        store,
        state,
    }
}

fn metadata() -> ThreadPersistenceMetadata {
    ThreadPersistenceMetadata {
        cwd: Some(std::env::current_dir().expect("cwd")),
        model_provider: "test-provider".to_string(),
        memory_mode: ThreadMemoryMode::Enabled,
        rollout_image_mode: RolloutImageMode::Inline,
    }
}

fn create_params(thread_id: ThreadId) -> CreateThreadParams {
    CreateThreadParams {
        attached_thread: false,
        creator_user_id: None,
        creator_account_id: None,
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        parent_thread_id: None,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "test_originator".to_string(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode: ThreadHistoryMode::Legacy,
        history_base: None,
        last_inherited_turn_id: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: None,
        metadata: metadata(),
    }
}

fn user_message(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
        client_id: None,
        message: message.to_string(),
        images: None,
        local_images: Vec::new(),
        text_elements: Vec::new(),
        ..Default::default()
    }))
}

async fn messages(path: &Path) -> Vec<String> {
    let (items, _, parse_errors) = RolloutRecorder::load_rollout_items(path)
        .await
        .expect("load rollout items");
    assert_eq!(parse_errors, 0, "{}", path.display());
    items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::UserMessage(event),
                ..
            } => Some(event.message.clone()),
            _ => None,
        })
        .collect()
}

/// Appends user messages to a cold thread: resume, append, flush, shut down.
async fn append(home: &Home, thread_id: ThreadId, texts: &[&str]) {
    home.store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: None,
            history: None,
            include_archived: false,
            metadata: metadata(),
        })
        .await
        .expect("resume thread");
    home.store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: texts.iter().map(|text| user_message(text)).collect(),
        })
        .await
        .expect("append");
    home.store.flush_thread(thread_id).await.expect("flush");
    home.store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown");
}

/// Appends one completed user-message item, the form an item-based thread
/// (like the 0.172 fixture) persists.
async fn home_append_item(home: &Home, thread_id: ThreadId) {
    home.store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: None,
            history: None,
            include_archived: false,
            metadata: metadata(),
        })
        .await
        .expect("resume thread");
    let item = RolloutItem::EventMsg(EventMsg::ItemCompleted(
        codex_protocol::protocol::ItemCompletedEvent {
            content_token_count: None,
            thread_id,
            turn_id: "turn-new-build".to_string(),
            item: codex_protocol::items::TurnItem::UserMessage(
                codex_protocol::items::UserMessageItem {
                    id: "item-new-build".to_string(),
                    client_id: None,
                    content: Vec::new(),
                },
            ),
            started_at_ms: Some(0),
            completed_at_ms: 1,
        },
    ));
    home.store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![item],
        })
        .await
        .expect("append");
    home.store.flush_thread(thread_id).await.expect("flush");
    home.store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown");
}

async fn create(home: &Home, text: &str) -> ThreadId {
    let thread_id = ThreadId::default();
    let live = crate::LiveThread::create(home.store.clone(), create_params(thread_id))
        .await
        .expect("create thread");
    live.append_items(&[user_message(text)])
        .await
        .expect("append");
    live.persist(crate::PersistContext::Standard)
        .await
        .expect("persist");
    live.flush().await.expect("flush");
    live.shutdown().await.expect("shutdown");
    thread_id
}

async fn export(home: &Home, thread_id: ThreadId, archive_source: bool) -> std::path::PathBuf {
    home.store
        .export_thread_archive(ExportThreadArchiveParams {
            thread_id,
            archive_source,
        })
        .await
        .expect("export")
        .archive_path
}

async fn import(
    home: &Home,
    archive_path: std::path::PathBuf,
) -> crate::ThreadStoreResult<crate::ImportedThreadArchive> {
    home.store
        .import_thread_archive(ImportThreadArchiveParams { archive_path })
        .await
}

async fn read(home: &Home, thread_id: ThreadId) -> crate::StoredThread {
    home.store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await
        .expect("read thread")
}

async fn set_goal(home: &Home, thread_id: ThreadId, objective: &str) -> codex_state::ThreadGoal {
    let at = chrono::DateTime::from_timestamp_millis(1_800_000_000_000).expect("timestamp");
    let goal = codex_state::ThreadGoal {
        thread_id,
        goal_id: format!("goal-{objective}"),
        objective: objective.to_string(),
        status: codex_state::ThreadGoalStatus::Active,
        token_budget: Some(100),
        tokens_used: 7,
        time_used_seconds: 3,
        created_at: at,
        updated_at: at,
    };
    home.state
        .thread_goals()
        .replace_thread_goal_snapshot(&goal)
        .await
        .expect("set goal");
    goal
}

async fn attachments(home: &Home, thread_id: ThreadId) -> Vec<(String, String, serde_json::Value)> {
    home.state
        .list_thread_attachments(thread_id, /*cursor*/ None, /*limit*/ 10)
        .await
        .expect("list attachments")
        .attachments
        .into_iter()
        .map(|attachment| {
            (
                attachment.attachment_type,
                attachment.identity_key,
                attachment.payload,
            )
        })
        .collect()
}

/// Files whose name carries the thread id anywhere under `dir`.
fn rollout_files(dir: &Path, thread_id: ThreadId) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    name.starts_with("rollout-") && name.contains(&thread_id.to_string())
                })
            {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[tokio::test]
async fn imports_an_archive_written_by_fork_0_172_0() {
    let target = home().await;
    let archive_path = target.path.join("thread-0.172.0.codex-thread.zst");
    std::fs::write(&archive_path, ARCHIVE_0_172_0).expect("write fixture archive");
    let thread_id = ThreadId::from_string(ARCHIVE_0_172_0_THREAD).expect("thread id");

    let imported = import(&target, archive_path)
        .await
        .expect("0.177 imports a 0.172 archive");
    assert_eq!(imported.thread_id, thread_id);
    assert!(imported.rollout_path.starts_with(&target.path));

    // Every line the old build wrote decodes on the new one.
    let (items, rollout_thread, parse_errors) =
        RolloutRecorder::load_rollout_items(&imported.rollout_path)
            .await
            .expect("load imported rollout");
    assert_eq!(rollout_thread, Some(thread_id));
    assert_eq!((items.len(), parse_errors), (ARCHIVE_0_172_0_LINES, 0));

    let stored = read(&target, thread_id).await;
    assert!(stored.archived_at.is_none());

    let goal = target
        .state
        .thread_goals()
        .get_thread_goal(thread_id)
        .await
        .expect("read goal")
        .expect("the goal moves with the thread");
    assert_eq!(goal.objective, "cross-version fixture");
    assert_eq!(goal.token_budget, Some(1000));
    assert_eq!(
        attachments(&target, thread_id).await,
        vec![(
            "fixture".to_string(),
            "v0.172".to_string(),
            serde_json::json!({"written_by": "0.172.0"})
        )]
    );

    // The new build continues the old thread in place.
    home_append_item(&target, thread_id).await;
    let (items, _, parse_errors) = RolloutRecorder::load_rollout_items(&imported.rollout_path)
        .await
        .expect("reload imported rollout");
    assert_eq!((items.len(), parse_errors), (ARCHIVE_0_172_0_LINES + 1, 0));
}

#[tokio::test]
async fn a_move_returns_to_the_daemon_holding_its_archived_copy() {
    let a = home().await;
    let b = home().await;
    let thread_id = create(&a, "on a").await;
    set_goal(&a, thread_id, "a").await;

    // A -> B, exact move: A keeps an archived copy.
    let archive = export(&a, thread_id, /*archive_source*/ true).await;
    import(&b, archive).await.expect("a -> b");
    assert!(read(&a, thread_id).await.archived_at.is_some());

    // B carries on, then moves the thread back.
    append(&b, thread_id, &["on b"]).await;
    let goal_b = set_goal(&b, thread_id, "b").await;
    b.state
        .add_thread_attachment(thread_id, "role", "b", &serde_json::json!({"on": "b"}))
        .await
        .expect("attachment on b");
    let archive = export(&b, thread_id, /*archive_source*/ true).await;
    let back = import(&a, archive)
        .await
        .expect("b -> a lands on the archived copy");

    assert_eq!(back.thread_id, thread_id);
    assert!(read(&a, thread_id).await.archived_at.is_none());
    assert_eq!(messages(&back.rollout_path).await, vec!["on a", "on b"]);
    // B's state wins, and the archived copy is gone: one rollout, unarchived.
    assert_eq!(
        a.state
            .thread_goals()
            .get_thread_goal(thread_id)
            .await
            .expect("read goal"),
        Some(goal_b)
    );
    assert_eq!(
        attachments(&a, thread_id).await,
        vec![(
            "role".to_string(),
            "b".to_string(),
            serde_json::json!({"on": "b"})
        )]
    );
    assert_eq!(
        rollout_files(&a.path, thread_id),
        vec![back.rollout_path.clone()]
    );
    assert!(
        !back
            .rollout_path
            .starts_with(a.path.join(codex_rollout::ARCHIVED_SESSIONS_SUBDIR))
    );

    // And it can go round again.
    append(&a, thread_id, &["on a again"]).await;
    let archive = export(&a, thread_id, /*archive_source*/ true).await;
    let again = import(&b, archive).await.expect("a -> b again");
    assert_eq!(
        messages(&again.rollout_path).await,
        vec!["on a", "on b", "on a again"]
    );
}

/// The generation drain's sequence: a snapshot export (`archiveSource: false`),
/// import on the destination, then `thread/archive` at the source. The thread
/// later moves back from the destination onto that archived copy.
#[tokio::test]
async fn the_drains_snapshot_then_archive_move_can_return() {
    let a = home().await;
    let b = home().await;
    let thread_id = create(&a, "on a").await;
    set_goal(&a, thread_id, "a").await;

    let archive = export(&a, thread_id, /*archive_source*/ false).await;
    assert!(read(&a, thread_id).await.archived_at.is_none());
    import(&b, archive).await.expect("a -> b");
    a.store
        .archive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("fence a after the import");
    assert!(read(&a, thread_id).await.archived_at.is_some());

    append(&b, thread_id, &["on b"]).await;
    let goal_b = set_goal(&b, thread_id, "b").await;
    let archive = export(&b, thread_id, /*archive_source*/ false).await;
    let back = import(&a, archive)
        .await
        .expect("b -> a lands on the copy the drain archived");
    b.store
        .archive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("fence b after the import");

    assert!(read(&a, thread_id).await.archived_at.is_none());
    assert_eq!(messages(&back.rollout_path).await, vec!["on a", "on b"]);
    assert_eq!(
        a.state
            .thread_goals()
            .get_thread_goal(thread_id)
            .await
            .expect("read goal"),
        Some(goal_b)
    );
    assert_eq!(
        rollout_files(&a.path, thread_id),
        vec![back.rollout_path.clone()]
    );

    // A third hop onto B's archived copy works the same way.
    append(&a, thread_id, &["on a again"]).await;
    let archive = export(&a, thread_id, /*archive_source*/ false).await;
    let again = import(&b, archive).await.expect("a -> b again");
    assert_eq!(
        messages(&again.rollout_path).await,
        vec!["on a", "on b", "on a again"]
    );
}

#[tokio::test]
async fn a_move_back_refuses_an_archived_copy_that_diverged() {
    let a = home().await;
    let b = home().await;
    let thread_id = create(&a, "shared").await;
    let goal_a = set_goal(&a, thread_id, "a").await;

    // A snapshot export leaves A writable; A writes after it, then archives.
    let archive = export(&a, thread_id, /*archive_source*/ false).await;
    import(&b, archive).await.expect("a -> b");
    append(&a, thread_id, &["only on a"]).await;
    a.store
        .archive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("archive a");
    let before = rollout_files(&a.path, thread_id);

    append(&b, thread_id, &["only on b"]).await;
    let archive = export(&b, thread_id, /*archive_source*/ true).await;
    let err = import(&a, archive)
        .await
        .expect_err("a diverged archived copy must not be replaced");
    assert!(matches!(err, ThreadStoreError::Conflict { .. }), "{err:?}");

    // A's archived copy is untouched.
    assert_eq!(rollout_files(&a.path, thread_id), before);
    assert!(read(&a, thread_id).await.archived_at.is_some());
    assert_eq!(messages(&before[0]).await, vec!["shared", "only on a"]);
    assert_eq!(
        a.state
            .thread_goals()
            .get_thread_goal(thread_id)
            .await
            .expect("read goal"),
        Some(goal_a)
    );
}

#[tokio::test]
async fn a_failed_move_back_restores_the_archived_copy() {
    let a = home().await;
    let b = home().await;
    let thread_id = create(&a, "on a").await;
    let goal_a = set_goal(&a, thread_id, "a").await;
    a.state
        .add_thread_attachment(thread_id, "role", "a", &serde_json::json!({"on": "a"}))
        .await
        .expect("attachment on a");

    let archive = export(&a, thread_id, /*archive_source*/ true).await;
    let on_b = import(&b, archive).await.expect("a -> b");
    append(&b, thread_id, &["on b"]).await;
    let archive = export(&b, thread_id, /*archive_source*/ true).await;
    let before = rollout_files(&a.path, thread_id);

    // A stray, different file at the rollout's unarchived path on A makes the
    // install refuse after the archived copy was set aside.
    let relative = on_b
        .rollout_path
        .strip_prefix(&b.path)
        .expect("rollout under home b");
    let blocker = a.path.join(relative);
    std::fs::create_dir_all(blocker.parent().expect("parent")).expect("mkdir");
    std::fs::write(&blocker, b"{}\n").expect("write blocker");

    let err = import(&a, archive)
        .await
        .expect_err("the install conflicts with the stray file");
    assert!(matches!(err, ThreadStoreError::Conflict { .. }), "{err:?}");
    std::fs::remove_file(&blocker).expect("remove blocker");

    assert_eq!(rollout_files(&a.path, thread_id), before);
    let stored = read(&a, thread_id).await;
    assert!(stored.archived_at.is_some());
    assert_eq!(stored.rollout_path.as_deref(), Some(before[0].as_path()));
    assert_eq!(
        a.state
            .thread_goals()
            .get_thread_goal(thread_id)
            .await
            .expect("read goal"),
        Some(goal_a)
    );
    assert_eq!(
        attachments(&a, thread_id).await,
        vec![(
            "role".to_string(),
            "a".to_string(),
            serde_json::json!({"on": "a"})
        )]
    );
}
