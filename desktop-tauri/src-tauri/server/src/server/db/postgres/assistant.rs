use std::collections::HashMap;

use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::core::assistant_images::{
    generate_image_id, valid_image_id, MAX_STORAGE_BYTES,
};
use crate::server::core::assistant_sessions::{
    collect_image_ids, prepare_fork_messages, prepare_save, replace_image_ids, truncate_title,
    validate_fork_id,
};
use crate::server::errors::GatewayError;
use crate::server::logging;

const ASSISTANT_WRITE_LOCK: i64 = i64::from_be_bytes(*b"A2APIASS");
const IMAGE_USAGE_SQL: &str =
    "SELECT COALESCE(SUM(octet_length(bytes)), 0) FROM agent2api.assistant_images";
const IMAGE_INSERT_SQL: &str =
    "INSERT INTO agent2api.assistant_images (id, session_id, mime, bytes, created_at)
     VALUES ($1, $2, $3, $4, $5)";

type SummaryRow = (Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>, i64, i64, bool);
type SessionRow = (Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>, i64, i64, bool, String);

pub struct AssistantRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> AssistantRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn list(&self) -> Result<Vec<Value>, String> {
        let rows: Vec<SummaryRow> = sqlx::query_as(
            "SELECT id, title, model, reasoning, created_at, updated_at, title_generated
             FROM agent2api.assistant_sessions ORDER BY updated_at DESC, id",
        )
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        rows.into_iter().map(summary).collect()
    }

    pub async fn get_summary(&self, id: &str) -> Result<Option<Value>, String> {
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        read_summary(&mut conn, id.trim()).await
    }

    pub async fn exists(&self, id: &str) -> Result<bool, String> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent2api.assistant_sessions WHERE id = $1)")
            .bind(id.trim().as_bytes())
            .fetch_one(self.pool)
            .await
            .map_err(storage_error)
    }

    pub async fn get(&self, id: &str) -> Result<Option<Value>, String> {
        let row: Option<SessionRow> = sqlx::query_as(
            "SELECT id, title, model, reasoning, created_at, updated_at, title_generated, messages
             FROM agent2api.assistant_sessions WHERE id = $1",
        )
        .bind(id.trim().as_bytes())
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?;
        row.map(session).transpose()
    }

    pub async fn save(&self, payload: &Value) -> Result<Value, String> {
        let write = prepare_save(payload)?;
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let row: SummaryRow = sqlx::query_as(
            "INSERT INTO agent2api.assistant_sessions AS sessions
                 (id, title, messages, model, reasoning, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $6)
             ON CONFLICT (id) DO UPDATE SET
                 title = CASE WHEN sessions.title_generated THEN sessions.title ELSE EXCLUDED.title END,
                 messages = EXCLUDED.messages, model = EXCLUDED.model,
                 reasoning = EXCLUDED.reasoning, updated_at = EXCLUDED.updated_at
             RETURNING id, title, model, reasoning, created_at, updated_at, title_generated",
        )
        .bind(write.id.as_bytes())
        .bind(write.title.as_bytes())
        .bind(write.messages)
        .bind(write.model.map(str::as_bytes))
        .bind(write.reasoning.map(str::as_bytes))
        .bind(logging::now_ms())
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        summary(row)
    }

    pub async fn set_title(
        &self,
        id: &str,
        expected_messages: &Value,
        title: &str,
    ) -> Result<Value, String> {
        let expected = serde_json::to_string(expected_messages).map_err(|error| error.to_string())?;
        let title = truncate_title(title);
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        sqlx::query(
            "UPDATE agent2api.assistant_sessions SET title = $2, title_generated = true
             WHERE id = $1 AND NOT title_generated AND messages = $3",
        )
        .bind(id.as_bytes())
        .bind(title.as_bytes())
        .bind(expected)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        let result = read_summary(&mut tx, id.trim()).await?.ok_or("会话不存在")?;
        tx.commit().await.map_err(storage_error)?;
        Ok(result)
    }

    pub async fn fork(&self, id: &str, new_id: &str, message_id: &str) -> Result<Value, String> {
        validate_fork_id(id, new_id)?;
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let (title, raw, model, reasoning): (Vec<u8>, String, Option<Vec<u8>>, Option<Vec<u8>>) =
            sqlx::query_as(
                "SELECT title, messages, model, reasoning FROM agent2api.assistant_sessions WHERE id = $1",
            )
            .bind(id.as_bytes())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?
            .ok_or("原会话不存在")?;
        let mut messages = prepare_fork_messages(&raw, message_id)?;
        let title = truncate_title(&format!("{} · 分叉", utf8(title)?));
        let now = logging::now_ms();
        sqlx::query(
            "INSERT INTO agent2api.assistant_sessions
                 (id, title, model, reasoning, created_at, updated_at, title_generated)
             VALUES ($1, $2, $3, $4, $5, $5, true)",
        )
        .bind(new_id.as_bytes())
        .bind(title.as_bytes())
        .bind(model)
        .bind(reasoning)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|_| "新会话 id 已存在或无法创建")?;
        copy_referenced_images(&mut tx, id, new_id, &mut messages, now).await?;
        let row = sqlx::query_as(
            "UPDATE agent2api.assistant_sessions SET messages = $2 WHERE id = $1
             RETURNING id, title, model, reasoning, created_at, updated_at, title_generated, messages",
        )
        .bind(new_id.as_bytes())
        .bind(messages.to_string())
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        session(row)
    }

    pub async fn remove(&self, id: &str) -> Result<bool, String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let deleted = sqlx::query("DELETE FROM agent2api.assistant_sessions WHERE id = $1")
            .bind(id.trim().as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?
            .rows_affected();
        tx.commit().await.map_err(storage_error)?;
        Ok(deleted != 0)
    }

    pub async fn clear(&self) -> Result<usize, String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let deleted = sqlx::query("DELETE FROM agent2api.assistant_sessions")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?
            .rows_affected();
        tx.commit().await.map_err(storage_error)?;
        Ok(deleted as usize)
    }

    pub async fn migrate_model_ids(
        &self,
        mapping: &HashMap<String, String>,
    ) -> Result<usize, String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let mut changed = 0;
        // SQLite NOCASE folds ASCII only. Byte escaping also handles UTF-8 and
        // zero bytes losslessly before applying the same ASCII fold.
        for (old, new) in mapping {
            if old.eq_ignore_ascii_case(new) {
                continue;
            }
            changed += sqlx::query(
                "UPDATE agent2api.assistant_sessions SET model = $1
                 WHERE translate(encode(model, 'escape'), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')
                     = translate(encode($2::bytea, 'escape'), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')",
            )
            .bind(new.as_bytes())
            .bind(old.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?
            .rows_affected() as usize;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(changed)
    }

    pub async fn images_available(&self) -> Result<(), GatewayError> {
        let used: i64 = sqlx::query_scalar(IMAGE_USAGE_SQL)
            .fetch_one(self.pool)
            .await
            .map_err(|_| GatewayError::with_status(503, "助手图片存储无法读取"))?;
        if used >= MAX_STORAGE_BYTES {
            return Err(GatewayError::with_status(
                507,
                "助手图片存储已满，请删除不再需要的历史会话",
            ));
        }
        Ok(())
    }

    pub async fn store_images(
        &self,
        session: &str,
        images: Vec<(Vec<u8>, String)>,
    ) -> Result<Vec<String>, GatewayError> {
        self.store_images_with_limit(session, images, MAX_STORAGE_BYTES).await
    }

    async fn store_images_with_limit(
        &self,
        session: &str,
        images: Vec<(Vec<u8>, String)>,
        limit: i64,
    ) -> Result<Vec<String>, GatewayError> {
        let ids = (0..images.len())
            .map(|_| generate_image_id().ok_or_else(|| GatewayError::new("无法生成助手图片 ID")))
            .collect::<Result<Vec<_>, _>>()?;
        let mut tx = self.begin_write().await.map_err(|_| GatewayError::new("无法保存助手图片"))?;
        let used: i64 = sqlx::query_scalar(IMAGE_USAGE_SQL)
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| GatewayError::new("无法读取助手图片存储用量"))?;
        let total = images.iter().fold(used, |sum, (bytes, _)| sum.saturating_add(bytes.len() as i64));
        if total > limit {
            return Err(GatewayError::with_status(
                507,
                "助手图片存储已满，图片已生成但未保存，请删除不再需要的历史会话",
            ));
        }
        for (id, (bytes, mime)) in ids.iter().zip(images) {
            sqlx::query(IMAGE_INSERT_SQL)
                .bind(id)
                .bind(session.as_bytes())
                .bind(mime.as_bytes())
                .bind(bytes)
                .bind(logging::now_ms())
                .execute(&mut *tx)
                .await
                .map_err(image_write_error)?;
        }
        tx.commit().await.map_err(image_write_error)?;
        Ok(ids)
    }

    pub async fn read_image(
        &self,
        id: &str,
        session: Option<&str>,
    ) -> Result<Option<(Vec<u8>, String)>, String> {
        if !valid_image_id(id) {
            return Ok(None);
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT bytes, mime FROM agent2api.assistant_images
             WHERE id = $1 AND ($2::bytea IS NULL OR session_id = $2)",
        )
        .bind(id)
        .bind(session.map(str::as_bytes))
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?;
        row.map(|(bytes, mime)| Ok((bytes, utf8(mime)?))).transpose()
    }

    async fn begin_write(&self) -> Result<Transaction<'a, Postgres>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await?;
        // SQLite serialized session deletion, forks and image quota checks.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(ASSISTANT_WRITE_LOCK)
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}

async fn copy_referenced_images(
    conn: &mut PgConnection,
    source_id: &str,
    new_id: &str,
    messages: &mut Value,
    now: i64,
) -> Result<(), String> {
    let mut replacements = HashMap::new();
    collect_image_ids(messages, &mut replacements);
    if replacements.is_empty() {
        return Ok(());
    }
    let mut total: i64 = sqlx::query_scalar(IMAGE_USAGE_SQL)
        .fetch_one(&mut *conn)
        .await
        .map_err(|_| "无法读取图片用量")?;
    for (old, new) in &mut replacements {
        let bytes: i32 = sqlx::query_scalar(
            "SELECT octet_length(bytes) FROM agent2api.assistant_images
             WHERE id = $1 AND session_id = $2",
        )
        .bind(old.as_str())
        .bind(source_id.as_bytes())
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?
        .ok_or("原会话的图片已不存在，无法完整复制")?;
        total = total.saturating_add(i64::from(bytes));
        if total > MAX_STORAGE_BYTES {
            return Err("助手图片存储已满，无法复制会话".into());
        }
        *new = generate_image_id().ok_or("无法生成图片 id")?;
        sqlx::query(
            "INSERT INTO agent2api.assistant_images (id, session_id, mime, bytes, created_at)
             SELECT $1, $2, mime, bytes, $3 FROM agent2api.assistant_images
             WHERE id = $4 AND session_id = $5",
        )
        .bind(new.as_str())
        .bind(new_id.as_bytes())
        .bind(now)
        .bind(old.as_str())
        .bind(source_id.as_bytes())
        .execute(&mut *conn)
        .await
        .map_err(|_| "图片复制失败")?;
    }
    replace_image_ids(messages, &replacements);
    Ok(())
}

async fn read_summary(conn: &mut PgConnection, id: &str) -> Result<Option<Value>, String> {
    let row: Option<SummaryRow> = sqlx::query_as(
        "SELECT id, title, model, reasoning, created_at, updated_at, title_generated
         FROM agent2api.assistant_sessions WHERE id = $1",
    )
    .bind(id.as_bytes())
    .fetch_optional(conn)
    .await
    .map_err(storage_error)?;
    row.map(summary).transpose()
}

fn summary(row: SummaryRow) -> Result<Value, String> {
    let (id, title, model, reasoning, created_at, updated_at, title_generated) = row;
    Ok(json!({
        "id": utf8(id)?, "title": utf8(title)?,
        "model": model.map(utf8).transpose()?, "reasoning": reasoning.map(utf8).transpose()?,
        "createdAt": created_at, "updatedAt": updated_at, "titleGenerated": title_generated,
    }))
}

fn session(row: SessionRow) -> Result<Value, String> {
    let (id, title, model, reasoning, created_at, updated_at, title_generated, messages) = row;
    let mut value = summary((id, title, model, reasoning, created_at, updated_at, title_generated))?;
    value["messages"] = serde_json::from_str(&messages).unwrap_or_else(|_| json!([]));
    Ok(value)
}

fn utf8(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "PostgreSQL assistant value is not UTF-8".into())
}

fn storage_error(error: sqlx::Error) -> String {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => format!("PostgreSQL assistant operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL assistant data".to_owned(),
    }
}

fn image_write_error(_error: sqlx::Error) -> GatewayError {
    GatewayError::new("助手图片保存失败，图片已生成，请勿自动重发")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::core::{assistant_images as images, assistant_sessions as sessions};
    use crate::server::db::postgres::{run_blocking, PostgresStore};

    #[tokio::test]
    #[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
    async fn assistant_fork_and_quota_preserve_transaction_boundaries() -> Result<(), String> {
        let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
            .expect("start the disposable PostgreSQL fixture");
        let store = PostgresStore::connect(&url).await?;
        let assistant = store.assistant();
        let source = "assistant-fixture-source";
        let fork_id = "assistant-fixture-fork";
        assistant.save(&json!({"id": source, "title": "Initial"})).await?;
        let image = (vec![0, 255, 0, 42], "image/png".to_owned());
        let image_id = assistant
            .store_images(source, vec![image.clone()])
            .await
            .map_err(|error| error.message)?
            .remove(0);
        let messages = json!([
            {"id": "one", "role": "user", "image": {"id": image_id, "mime": "image/png"}},
            {"id": "two", "role": "assistant", "toolCalls": [{"id": "tool-one"}]},
            {"id": "three", "role": "tool", "toolCallId": "tool-one", "link": format!("image:{image_id}")},
            {"id": "four", "role": "user", "content": "after the fork"},
        ]);
        assistant
            .save(&json!({"id": source, "title": "Initial", "messages": messages}))
            .await?;
        let stale_title = assistant.set_title(source, &json!([]), "stale").await?;
        assert_eq!(stale_title["title"], "Initial");
        let generated = assistant.set_title(source, &messages, "Generated").await?;
        assert_eq!(generated["titleGenerated"], true);
        let saved = assistant
            .save(&json!({"id": source, "title": "Ignored", "messages": messages}))
            .await?;
        assert_eq!(saved["title"], "Generated");

        let fork = assistant.fork(source, fork_id, "two").await?;
        assert_eq!(fork["title"], "Generated · 分叉");
        assert_eq!(fork["messages"].as_array().unwrap().len(), 3);
        let new_image_id = fork["messages"][0]["image"]["id"].as_str().unwrap();
        assert_ne!(new_image_id, image_id);
        assert_eq!(fork["messages"][2]["link"], format!("image:{new_image_id}"));
        assert_eq!(assistant.read_image(new_image_id, Some(fork_id)).await?, Some(image.clone()));
        assert_eq!(assistant.read_image(new_image_id, Some(source)).await?, None);

        // A reference to another session's attached image must roll back the fork.
        assistant.save(&json!({
            "id": source,
            "messages": [{"image": {"id": new_image_id, "mime": "image/png"}}],
        })).await?;
        assert!(assistant.fork(source, "assistant-fixture-failed-fork", "").await.is_err());
        assert!(!assistant.exists("assistant-fixture-failed-fork").await?);
        assert!(assistant.remove(source).await?);
        assert_eq!(assistant.read_image(&image_id, None).await?, None);
        assert_eq!(assistant.read_image(new_image_id, Some(fork_id)).await?, Some(image.clone()));
        assert!(assistant.remove(fork_id).await?);
        assert_eq!(assistant.read_image(new_image_id, None).await?, None);

        let quota = "assistant-fixture-quota";
        assistant.save(&json!({"id": quota})).await?;
        let (left, right) = tokio::join!(
            assistant.store_images_with_limit(quota, vec![image.clone()], 7),
            assistant.store_images_with_limit(quota, vec![image], 7),
        );
        match (left, right) {
            (Ok(ids), Err(error)) | (Err(error), Ok(ids)) => {
                assert_eq!(ids.len(), 1);
                assert_eq!(error.status_code, 507);
            }
            _ => panic!("only one concurrent write should fit the quota"),
        }
        assert!(assistant.remove(quota).await?);
        verify_runtime_assistant(&url)?;
        Ok(())
    }

    fn verify_runtime_assistant(url: &str) -> Result<(), String> {
        let store = run_blocking(|| PostgresStore::connect(url))?;
        sessions::install_postgres(store)?;

        let source = "assistant-runtime-source";
        let target = "assistant-runtime-fork";
        sessions::save(&json!({
            "id": source, "title": "Runtime", "model": "Original-Model",
        }))?;
        assert!(sessions::exists(source));
        assert_eq!(sessions::list()[0]["id"], source);
        let mut mapping = HashMap::new();
        mapping.insert("original-model".to_string(), "Migrated-Model".to_string());
        assert_eq!(sessions::migrate_model_ids(&mapping), 1);
        assert_eq!(sessions::get_summary(source).unwrap()["model"], "Migrated-Model");

        images::available().map_err(|error| error.message)?;
        let image = (vec![0, 127, 255], "image/png".to_string());
        let image_id = images::store(source, vec![image.clone()])
            .map_err(|error| error.message)?
            .remove(0);
        assert_eq!(images::read(&image_id, Some(source)), Some(image.clone()));
        assert_eq!(images::read(&image_id, Some(target)), None);
        let messages = json!([
            {"id": "u", "role": "user", "image": {"id": image_id, "mime": "image/png"}},
            {"id": "a", "role": "assistant", "content": "answer"},
        ]);
        sessions::save(&json!({"id": source, "title": "Runtime", "messages": messages}))?;
        assert_eq!(sessions::get(source).unwrap()["messages"], messages);
        assert_eq!(sessions::set_title(source, &messages, "Generated")?["title"], "Generated");
        let fork = sessions::fork(source, target, "a")?;
        let copied_id = fork["messages"][0]["image"]["id"].as_str().unwrap();
        assert_ne!(copied_id, image_id);
        assert_eq!(images::read(copied_id, Some(target)), Some(image.clone()));
        assert!(sessions::remove(source));
        assert_eq!(images::read(&image_id, None), None);
        assert_eq!(images::read(copied_id, Some(target)), Some(image));
        assert_eq!(sessions::clear(), 1);
        assert_eq!(images::read(copied_id, None), None);
        Ok(())
    }
}
