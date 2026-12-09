use serde_json::{json, Value};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use crate::server::core::tool_services::{
    image_config::ImageConfig,
    image_jobs::{
        check_admission, encoded_result, missing_file, missing_job, random_id, storage_error,
        validate_file_id, ImageFile, ImageJob, NewJob,
    },
};
use crate::server::{errors::GatewayError, logging};

#[cfg(test)]
#[path = "tool_images_tests.rs"]
mod tests;

pub(crate) struct ToolImagesRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> ToolImagesRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn find_request(
        &self,
        owner: &str,
        request_id: &str,
    ) -> Result<Option<ImageJob>, GatewayError> {
        let mut tx = self.maintained().await?;
        let job = find_request(&mut tx, owner, request_id).await?;
        tx.commit().await.map_err(sql_error)?;
        Ok(job)
    }

    pub(crate) async fn create(
        &self,
        config: &ImageConfig,
        input: NewJob<'_>,
    ) -> Result<(ImageJob, bool), GatewayError> {
        let id = random_id()?;
        let now = logging::now_ms();
        let (expires, deadline, reserve) = input.reservation(config, now);
        let mut tx = self.write_transaction().await?;
        maintain(&mut tx, now).await?;
        if let Some(job) = find_request(&mut tx, input.owner, input.request_id).await? {
            tx.commit().await.map_err(sql_error)?;
            return Ok((job, false));
        }
        let (running, recent, records): (i64, i64, i64) = sqlx::query_as(
            "SELECT
                count(*) FILTER (WHERE state = 'running'::bytea),
                count(*) FILTER (WHERE owner = $1 AND created_at > $2),
                count(*)
             FROM agent2api.tool_image_jobs",
        )
        .bind(input.owner.as_bytes())
        .bind(now.saturating_sub(60_000))
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?;
        let (used, reserved) = usage(&mut tx).await?;
        check_admission(config, running, recent, records, used.saturating_add(reserved), reserve)?;
        let job = sqlx::query(
            "INSERT INTO agent2api.tool_image_jobs
                (id,owner,request_id,request_hash,operation,provider,model,account_id,state,
                 created_at,updated_at,deadline_at,expires_at,reserved_bytes)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running'::bytea,$9,$9,$10,$11,$12)
             RETURNING *",
        )
        .bind(id.as_bytes())
        .bind(input.owner.as_bytes())
        .bind(input.request_id.as_bytes())
        .bind(input.request_hash.as_bytes())
        .bind(input.operation.as_bytes())
        .bind(input.target.provider.as_bytes())
        .bind(input.target.model.as_bytes())
        .bind(input.target.account_id.as_bytes())
        .bind(now)
        .bind(deadline)
        .bind(expires)
        .bind(reserve)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)
        .and_then(decode_job)?;
        tx.commit().await.map_err(sql_error)?;
        Ok((job, true))
    }

    pub(crate) async fn get(&self, id: &str) -> Result<ImageJob, GatewayError> {
        let mut tx = self.maintained().await?;
        let job = get_job(&mut tx, id.as_bytes()).await;
        tx.commit().await.map_err(sql_error)?;
        job
    }

    pub(crate) async fn list_with_usage(&self) -> Result<(Vec<ImageJob>, Value), GatewayError> {
        let mut tx = self.maintained().await?;
        let jobs = sqlx::query(
            "SELECT * FROM agent2api.tool_image_jobs ORDER BY created_at DESC, id DESC LIMIT 50",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?
        .into_iter()
        .map(decode_job)
        .collect::<Result<Vec<_>, _>>()?;
        let (used, reserved) = usage(&mut tx).await?;
        tx.commit().await.map_err(sql_error)?;
        Ok((jobs, json!({ "used_bytes": used, "reserved_bytes": reserved })))
    }

    pub(crate) async fn finish(
        &self,
        id: &str,
        result: Value,
        files: Vec<ImageFile>,
    ) -> Result<(), GatewayError> {
        let (total, encoded) = encoded_result(result, &files)?;
        let mut tx = self.write_transaction().await?;
        let row: Option<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT reserved_bytes, state FROM agent2api.tool_image_jobs WHERE id=$1 FOR UPDATE",
        )
        .bind(id.as_bytes())
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if !row.is_some_and(|(reserved, state)| state.as_slice() == b"running" && total <= reserved) {
            return Err(storage_error("图片已生成，但任务已结束或图片超过预留空间，请勿重新生图"));
        }
        for file in files {
            sqlx::query(
                "INSERT INTO agent2api.tool_image_files (id,job_id,mime,width,height,bytes)
                 VALUES ($1,$2,$3,$4,$5,$6)",
            )
            .bind(file.id.into_bytes())
            .bind(id.as_bytes())
            .bind(file.mime.into_bytes())
            .bind(i64::from(file.width))
            .bind(i64::from(file.height))
            .bind(file.bytes)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }
        sqlx::query(
            "UPDATE agent2api.tool_image_jobs SET state='succeeded'::bytea,
                reserved_bytes=0,result=$2,updated_at=$3 WHERE id=$1 AND state='running'::bytea",
        )
        .bind(id.as_bytes())
        .bind(encoded.into_bytes())
        .bind(logging::now_ms())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    pub(crate) async fn fail(
        &self,
        id: &str,
        uncertain: bool,
        message: &str,
    ) -> Result<(), GatewayError> {
        let state = if uncertain { "uncertain" } else { "failed" };
        let message: String = message.chars().take(2000).collect();
        let mut tx = self.write_transaction().await?;
        sqlx::query(
            "UPDATE agent2api.tool_image_jobs SET state=$2,reserved_bytes=0,
                error=$3,updated_at=$4 WHERE id=$1 AND state='running'::bytea",
        )
        .bind(id.as_bytes())
        .bind(state.as_bytes())
        .bind(message.into_bytes())
        .bind(logging::now_ms())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    pub(crate) async fn read_file(&self, id: &str) -> Result<(ImageJob, ImageFile), GatewayError> {
        validate_file_id(id)?;
        let now = logging::now_ms();
        let mut tx = self.maintained().await?;
        let file = sqlx::query(
            "SELECT f.job_id,f.mime,f.width,f.height,f.bytes
             FROM agent2api.tool_image_files f JOIN agent2api.tool_image_jobs j ON j.id=f.job_id
             WHERE f.id=$1 AND j.state='succeeded'::bytea AND j.expires_at>$2",
        )
        .bind(id.as_bytes())
        .bind(now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let Some(file) = file else {
            tx.commit().await.map_err(sql_error)?;
            return Err(missing_file());
        };
        let job_id: Vec<u8> = file.try_get("job_id").map_err(sql_error)?;
        let job = get_job(&mut tx, &job_id).await?;
        if job.state != "succeeded" || job.expires_at <= logging::now_ms() {
            tx.commit().await.map_err(sql_error)?;
            return Err(missing_file());
        }
        let dimension = |name: &str| {
            let value: i64 = file.try_get(name).map_err(sql_error)?;
            u32::try_from(value).map_err(|_| storage_error("图片尺寸记录异常"))
        };
        let file = ImageFile {
            id: id.to_string(),
            mime: text(&file, "mime")?,
            width: dimension("width")?,
            height: dimension("height")?,
            bytes: file.try_get("bytes").map_err(sql_error)?,
        };
        tx.commit().await.map_err(sql_error)?;
        Ok((job, file))
    }

    pub(crate) async fn delete(&self, id: &str) -> Result<(), GatewayError> {
        let mut tx = self.write_transaction().await?;
        let state: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT state FROM agent2api.tool_image_jobs WHERE id=$1 FOR UPDATE",
        )
        .bind(id.as_bytes())
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if state.as_deref() == Some(b"running") {
            return Err(GatewayError::with_status(409, "生成中的任务不能清理，请等待结束"));
        }
        sqlx::query("DELETE FROM agent2api.tool_image_files WHERE job_id=$1")
            .bind(id.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        sqlx::query(
            "UPDATE agent2api.tool_image_jobs SET state='expired'::bytea,
                result=NULL,error=$2,updated_at=$3 WHERE id=$1",
        )
        .bind(id.as_bytes())
        .bind("图片结果已清理，未重新生成".as_bytes())
        .bind(logging::now_ms())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    async fn maintained(&self) -> Result<Transaction<'_, Postgres>, GatewayError> {
        let mut tx = self.write_transaction().await?;
        maintain(&mut tx, logging::now_ms()).await?;
        Ok(tx)
    }

    async fn write_transaction(&self) -> Result<Transaction<'_, Postgres>, GatewayError> {
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        // Admission counts and storage reservations share the same transaction.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"a2images"))
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        Ok(tx)
    }
}

async fn find_request(
    conn: &mut PgConnection,
    owner: &str,
    request_id: &str,
) -> Result<Option<ImageJob>, GatewayError> {
    sqlx::query("SELECT * FROM agent2api.tool_image_jobs WHERE owner=$1 AND request_id=$2")
        .bind(owner.as_bytes())
        .bind(request_id.as_bytes())
        .fetch_optional(conn)
        .await
        .map_err(sql_error)?
        .map(decode_job)
        .transpose()
}

async fn get_job(conn: &mut PgConnection, id: &[u8]) -> Result<ImageJob, GatewayError> {
    sqlx::query("SELECT * FROM agent2api.tool_image_jobs WHERE id=$1")
        .bind(id)
        .fetch_optional(conn)
        .await
        .map_err(sql_error)?
        .ok_or_else(missing_job)
        .and_then(decode_job)
}

async fn usage(conn: &mut PgConnection) -> Result<(i64, i64), GatewayError> {
    sqlx::query_as(
        "SELECT COALESCE((SELECT SUM(octet_length(bytes)) FROM agent2api.tool_image_files),0)::bigint,
                COALESCE((SELECT SUM(reserved_bytes) FROM agent2api.tool_image_jobs),0)::bigint",
    )
    .fetch_one(conn)
    .await
    .map_err(sql_error)
}

async fn maintain(conn: &mut PgConnection, now: i64) -> Result<(), GatewayError> {
    sqlx::query(
        "UPDATE agent2api.tool_image_jobs SET state='uncertain'::bytea,
            reserved_bytes=0,updated_at=$1,error=$2 WHERE state='running'::bytea AND deadline_at<$1",
    )
    .bind(now)
    .bind("生成任务已超时或执行进程已停止，上游可能已消耗额度，未重新提交".as_bytes())
    .execute(&mut *conn)
    .await
    .map_err(sql_error)?;
    sqlx::query(
        "DELETE FROM agent2api.tool_image_files WHERE job_id IN (
            SELECT id FROM agent2api.tool_image_jobs WHERE expires_at<=$1 AND state<>'running'::bytea
         )",
    )
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(sql_error)?;
    sqlx::query(
        "UPDATE agent2api.tool_image_jobs SET result=NULL,state='expired'::bytea,
            reserved_bytes=0,error=$2 WHERE expires_at<=$1 AND state NOT IN ('running'::bytea,'expired'::bytea)",
    )
    .bind(now)
    .bind("图片结果已过期，未重新生成".as_bytes())
    .execute(&mut *conn)
    .await
    .map_err(sql_error)?;
    sqlx::query("DELETE FROM agent2api.tool_image_jobs WHERE state='expired'::bytea AND expires_at<$1")
        .bind(now.saturating_sub(7 * 24 * 60 * 60_000))
        .execute(conn)
        .await
        .map_err(sql_error)?;
    Ok(())
}

fn decode_job(row: PgRow) -> Result<ImageJob, GatewayError> {
    let result: Option<Vec<u8>> = row.try_get("result").map_err(sql_error)?;
    let error: Option<Vec<u8>> = row.try_get("error").map_err(sql_error)?;
    Ok(ImageJob {
        id: text(&row, "id")?,
        owner: text(&row, "owner")?,
        request_id: text(&row, "request_id")?,
        request_hash: text(&row, "request_hash")?,
        operation: text(&row, "operation")?,
        provider: text(&row, "provider")?,
        model: text(&row, "model")?,
        account_id: text(&row, "account_id")?,
        state: text(&row, "state")?,
        created_at: row.try_get("created_at").map_err(sql_error)?,
        updated_at: row.try_get("updated_at").map_err(sql_error)?,
        expires_at: row.try_get("expires_at").map_err(sql_error)?,
        result: result.and_then(|value| serde_json::from_slice(&value).ok()),
        error: error.map(utf8).transpose()?,
    })
}

fn text(row: &PgRow, column: &str) -> Result<String, GatewayError> {
    utf8(row.try_get::<Vec<u8>, _>(column).map_err(sql_error)?)
}

fn utf8(value: Vec<u8>) -> Result<String, GatewayError> {
    String::from_utf8(value).map_err(|_| storage_error("图片任务文本记录异常"))
}

fn sql_error(error: sqlx::Error) -> GatewayError {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => storage_error(format!("SQLSTATE {code}")),
        None => storage_error("数据库连接不可用"),
    }
}
