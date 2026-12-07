use super::*;
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::request_stats::{
    request_day_key, LocalDirectIngestItem, NewRequestEntry, RequestQuery, RequestStats, Retention,
};

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn local_direct_ingestion_preserves_refs_and_file_watermarks() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
    let runtime_store = run_blocking(|| PostgresStore::connect(&url))?;
    let stats = RequestStats::with_postgres(runtime_store, Retention::default);
    let model = "fixture-local-direct-model";
    let agent = "fixture-local-agent";
    let id = "fixture-local-direct\0id";
    let ts = 2_700_000_000_000;
    let mut entry = NewRequestEntry::new(model, 200);
    entry.id = id.to_owned();
    entry.ts = Some(ts);
    entry.prompt_tokens = 5;
    entry.completion_tokens = 3;
    entry.total_tokens = 8;
    let reference = LocalDirectRef {
        request_id: id.to_owned(),
        agent_id: agent.to_owned(),
        root_kind: "fixture".to_owned(),
        source_key: "fixture-local-source\0first".to_owned(),
        conversation_id: "conversation".to_owned(),
        conversation_title: "title\0fixture".to_owned(),
        workspace_uri: "file:///fixture".to_owned(),
        db_path: "/fixture/index".to_owned(),
        transcript_path: "/fixture/trace".to_owned(),
        step_index: 2,
        response_id: "response".to_owned(),
        ts,
        created_at: ts + 1,
        device_id: String::new(),
        device_name: String::new(),
    };
    let mut item = LocalDirectIngestItem { entry, reference };
    let mut file = LocalDirectFileState {
        file_path: "/fixture/index".to_owned(),
        agent_id: agent.to_owned(),
        mtime_ms: ts,
        size_bytes: 100,
        last_step_idx: 7,
        updated_at: ts + 1,
    };
    let result = stats
        .ingest_local_direct(vec![item.clone(), item.clone()], &[file.clone()])
        .expect("write through RequestStats");
    assert_eq!((result.inserted, result.deduped_existing), (1, 1));
    let detail = stats.request_detail(None, Some(id), Some(ts)).expect("detail");
    assert_eq!(detail["localDirect"]["conversationTitle"], "title\0fixture");
    let row_id = detail["rowId"].as_i64().expect("request row ID");
    assert_eq!(stats.list_missing_reasoning(agent)[0].row_id, row_id);

    item.entry.client_reasoning = "high".to_owned();
    item.entry.client_protocol = "responses".to_owned();
    file.last_step_idx = 1;
    file.updated_at += 1;
    let result = stats.ingest_local_direct(vec![item], &[file]).expect("duplicate ingest");
    assert_eq!((result.inserted, result.deduped_existing), (0, 1));
    assert_eq!(stats.local_direct_file_states(agent)["/fixture/index"].last_step_idx, 7);
    assert!(stats.list_missing_reasoning(agent).is_empty());
    assert_eq!(stats.apply_local_direct_reasoning_updates(&[(row_id, "low".to_owned())]), 1);
    let entry = store.request_stats().load(row_id).await?.expect("stored detail").entry;
    assert_eq!(entry.client_reasoning, "high");
    assert_eq!(entry.upstream_reasoning, "low");
    assert_eq!(stats.local_direct_agent_stats()[agent].total_tokens, 8);
    let day = store.request_stats().daily(&request_day_key(ts)).await?.expect("daily row");
    assert_eq!(day.requests, 1);

    let filter = RequestQuery { model: Some(model.to_owned()), ..Default::default() };
    assert_eq!(stats.clear_requests(&filter, false).expect("filtered cleanup").deleted, 1);
    assert!(stats.local_direct_ref_by_request(Some(row_id), Some(id)).is_none());
    assert_eq!(stats.local_direct_file_states(agent)["/fixture/index"].last_step_idx, 7);
    stats.clear_local_direct_file_states(Some(agent));
    assert!(stats.local_direct_file_states(agent).is_empty());
    Ok(())
}
