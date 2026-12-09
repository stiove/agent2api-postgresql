use super::*;
use crate::server::core::tool_services::{image_config::ImageTarget, image_jobs::ImageJobStore};
use crate::server::db::postgres::{run_blocking, PostgresStore};

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_tool_images_reserve_deduplicate_and_expire_results() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let pg = run_blocking(|| PostgresStore::connect(&url))?;
    fixture(pg).map_err(|error| error.message)
}

fn fixture(pg: PostgresStore) -> Result<(), GatewayError> {
    let store = ImageJobStore::Postgres(pg.clone());
    let target = ImageTarget {
        provider: "sample-provider".to_string(),
        model: "sample-model".to_string(),
        account_id: "sample-account".to_string(),
    };
    let config = ImageConfig { max_concurrency: 1, ..ImageConfig::default() };
    let create = |request_id| NewJob {
        owner: "fixture-owner",
        request_id,
        request_hash: "fixture-hash",
        operation: "edit",
        target: &target,
        count: 1,
        timeout: 1,
    };
    let (left, right) = run_blocking(|| async {
        let repo = pg.tool_images();
        tokio::try_join!(
            repo.create(&config, create("fixture-request")),
            repo.create(&config, create("fixture-request")),
        )
    })?;
    assert_ne!(left.1, right.1);
    let job = left.0;
    assert_eq!(job.id, right.0.id);
    assert!(store.find_request("other-owner", &job.request_id)?.is_none());
    assert_eq!(store.delete(&job.id).unwrap_err().status_code, 409);
    assert_eq!(
        store.create(&config, create("fixture-next")).err().unwrap().status_code,
        429,
    );

    let id = "a".repeat(64);
    let bytes = Vec::from([0, 1, 128, 255]);
    let file = || ImageFile {
        id: id.clone(),
        mime: "image/png".to_string(),
        width: 2,
        height: 3,
        bytes: bytes.clone(),
    };
    assert!(store.finish(&job.id, json!({}), vec![file(), file()]).is_err());
    assert_eq!(store.get(&job.id)?.state, "running");
    assert!(store.read_file(&id).is_err());
    store.finish(&job.id, json!({"opaque": "word\0text"}), vec![file()])?;
    let (parent, stored_file) = store.read_file(&id)?;
    assert_eq!(parent.owner, "fixture-owner");
    assert_eq!(parent.result.unwrap()["opaque"], "word\0text");
    assert_eq!(stored_file.bytes, bytes);
    assert_eq!(store.list_with_usage()?.1, json!({"used_bytes": 4, "reserved_bytes": 0}));
    store.delete(&job.id)?;
    assert!(store.read_file(&id).is_err());
    let (expired, created) = store.create(&config, create("fixture-request"))?;
    assert!(!created);
    assert_eq!(expired.state, "expired");
    assert_eq!(expired.id, job.id);

    let (next, _) = store.create(&config, create("fixture-next"))?;
    store.fail(&next.id, true, "fixture failure")?;
    assert_eq!(store.get(&next.id)?.state, "uncertain");
    assert_eq!(store.list_with_usage()?.1, json!({"used_bytes": 0, "reserved_bytes": 0}));
    Ok(())
}
