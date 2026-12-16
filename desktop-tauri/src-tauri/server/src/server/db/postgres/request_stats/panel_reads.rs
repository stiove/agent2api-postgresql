use crate::server::core::client::ClientEvidence;
use crate::server::request_stats::RequestSource;

use super::{decode, storage_error, RequestStatsRepository};

impl RequestStatsRepository<'_> {
    pub(crate) async fn recent_client_evidence(
        &self,
        limit: i64,
    ) -> Result<Vec<(String, i64, String, ClientEvidence)>, String> {
        let rows: Vec<(Vec<u8>, i64, Vec<u8>, String)> = sqlx::query_as(
            "SELECT id, ts, client, entry FROM agent2api.requests WHERE NOT log_cleared
             ORDER BY row_id DESC LIMIT $1",
        )
        .bind(limit)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        Ok(rows.into_iter().filter_map(|(id, ts, client, entry)| {
            let source: RequestSource = decode(&entry).ok()?;
            let evidence = source.evidence.filter(|item| !item.method.is_empty())?;
            Some((String::from_utf8(id).ok()?, ts, String::from_utf8(client).ok()?, evidence))
        }).collect())
    }

    pub(crate) async fn external_panel_revision(&self) -> Result<[i64; 4], String> {
        // Hash each row's identity with its MVCC transaction ID. A query
        // snapshot sees committed edits even when counts and timestamps stay
        // the same, and never sees writes from an uncommitted transaction.
        let (accounts, balances, samples, proxies) = sqlx::query_as(
            "SELECT
                (SELECT COALESCE(bit_xor(hashtextextended(id, xmin::text::bigint)), 0) FROM agent2api.accounts),
                (SELECT COALESCE(bit_xor(hashtextextended(encode(account_id,'hex'), xmin::text::bigint)), 0)
                 FROM agent2api.account_usage_records),
                (SELECT COALESCE(bit_xor(hashtextextended(encode(account_id,'hex') || ':' || encode(day,'hex') || ':' || ts::text,
                                                        xmin::text::bigint)), 0)
                 FROM agent2api.account_daily_balance_samples),
                (SELECT COALESCE(bit_xor(hashtextextended(key, xmin::text::bigint)), 0)
                 FROM agent2api.kv WHERE key IN ('proxyPool', 'proxySettings'))",
        )
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)?;
        Ok([accounts, balances, samples, proxies])
    }
}
