use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::server::core::{egress, update};
use crate::server::db::Db;
use crate::server::http::ok_json;
use crate::server::logging;
use crate::server::ServerState;

const WEBSITE_ORIGIN: &str = "https://agent2api.dev";
const KV_CLIENT_ID: &str = "voucherClientId";
const KV_CLAIMED_MAP: &str = "voucherClaimedMap";
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const ACTIVE_CACHE_TTL: Duration = Duration::from_secs(300);
const ACTIVE_ERROR_TTL: Duration = Duration::from_secs(60);

struct CachedActiveVoucher {
    data: Value,
    expires_at: Instant,
}

fn active_cache() -> &'static Mutex<Option<CachedActiveVoucher>> {
    static CACHE: OnceLock<Mutex<Option<CachedActiveVoucher>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

fn read_cached_active() -> Option<Value> {
    let guard = active_cache().lock().ok()?;
    let cached = guard.as_ref()?;
    (Instant::now() < cached.expires_at).then(|| cached.data.clone())
}

fn store_cached_active(data: Value, ttl: Duration) {
    if let Ok(mut guard) = active_cache().lock() {
        *guard = Some(CachedActiveVoucher {
            data,
            expires_at: Instant::now() + ttl,
        });
    }
}

fn invalidate_cached_active() {
    if let Ok(mut guard) = active_cache().lock() {
        *guard = None;
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ClaimedRecord {
    #[serde(default)]
    campaign_id: String,
    code: String,
    invite_url: String,
    claimed_at: i64,
    #[serde(default)]
    sponsor_name: String,
    #[serde(default)]
    headline: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    image_url: String,
    #[serde(default)]
    image_dark_url: String,
}

fn str_field(obj: &Value, key: &str) -> String {
    obj.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn enrich_record_from_campaign(record: &mut ClaimedRecord, campaign: &Value) -> bool {
    let cid = str_field(campaign, "id");
    if cid.is_empty() || (!record.campaign_id.is_empty() && record.campaign_id != cid) {
        return false;
    }
    let mut changed = false;
    if record.campaign_id.is_empty() {
        record.campaign_id = cid;
        changed = true;
    }
    let pairs = [
        ("sponsorName", &mut record.sponsor_name),
        ("headline", &mut record.headline),
        ("description", &mut record.description),
        ("imageUrl", &mut record.image_url),
        ("imageDarkUrl", &mut record.image_dark_url),
    ];
    for (key, slot) in pairs {
        let next = str_field(campaign, key);
        if !next.is_empty() && *slot != next {
            *slot = next;
            changed = true;
        }
    }
    let invite = str_field(campaign, "inviteUrl");
    if record.invite_url.is_empty() && !invite.is_empty() {
        record.invite_url = invite;
        changed = true;
    }
    changed
}

fn parse_claimed_record(campaign_id: &str, value: &Value) -> Option<ClaimedRecord> {
    let mut rec: ClaimedRecord = serde_json::from_value(value.clone()).ok()?;
    rec.code = rec.code.trim().to_string();
    if rec.code.is_empty() {
        return None;
    }
    if rec.campaign_id.trim().is_empty() {
        rec.campaign_id = campaign_id.trim().to_string();
    }
    Some(rec)
}

fn claimed_history(map: &ClaimedMap) -> Vec<ClaimedRecord> {
    let mut items: Vec<ClaimedRecord> = map
        .iter()
        .filter_map(|(cid, val)| parse_claimed_record(cid, val))
        .collect();
    items.sort_by(|a, b| {
        b.claimed_at
            .cmp(&a.claimed_at)
            .then_with(|| a.campaign_id.cmp(&b.campaign_id))
    });
    items
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimRequestBody {
    #[serde(default)]
    campaign_id: String,
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn err_response(status: StatusCode, message: impl Into<String>) -> Response {
    no_store((status, Json(json!({ "success": false, "error": message.into() }))).into_response())
}

fn generate_client_id() -> String {
    let mut bytes = [0u8; 16];
    if getrandom::getrandom(&mut bytes).is_err() {
        let now = logging::now_ms().to_le_bytes();
        bytes[..8].copy_from_slice(&now);
    }
    let mut hex = String::with_capacity(36);
    hex.push_str("a2a-");
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

type ClaimedMap = serde_json::Map<String, Value>;

enum VoucherStore<'a> {
    Sqlite(&'a Db),
    #[cfg(feature = "postgres-backend")]
    Postgres(&'a crate::server::db::postgres::PostgresStore),
}

impl<'a> VoucherStore<'a> {
    fn from_state(state: &'a ServerState) -> Option<Self> {
        #[cfg(feature = "postgres-backend")]
        if let Some(db) = state.postgres() {
            return Some(Self::Postgres(db));
        }
        state.db().map(Self::Sqlite)
    }

    async fn read(&self, key: &str) -> Result<Option<String>, String> {
        match self {
            Self::Sqlite(db) => db.with(|conn| {
                conn.query_row("SELECT value FROM kv WHERE key = ?1", [key], |row| row.get(0)).optional()
            }).ok_or("本地数据库不可用")?.map_err(|_| "读取兑换码记录失败".to_string()),
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(db) => db.reserved_value(key).await,
        }
    }

    async fn compare_and_set(&self, key: &str, old: Option<&str>, next: &str) -> Result<bool, String> {
        match self {
            Self::Sqlite(db) => db.with(|conn| {
                match old {
                    Some(previous) => conn.execute(
                        "UPDATE kv SET value = ?2 WHERE key = ?1 AND value = ?3",
                        [key, next, previous],
                    ),
                    None => conn.execute(
                        "INSERT INTO kv (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
                        [key, next],
                    ),
                }
            }).ok_or("本地数据库不可用")?.map(|n| n == 1).map_err(|_| "保存兑换码记录失败".to_string()),
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(db) => db.compare_reserved_value(key, old, next).await,
        }
    }

    async fn client_id(&self) -> Result<String, String> {
        let previous = self.read(KV_CLIENT_ID).await?;
        if let Some(id) = previous.as_deref().map(str::trim).filter(|id| id.len() >= 8) {
            return Ok(id.to_string());
        }
        let id = generate_client_id();
        if self.compare_and_set(KV_CLIENT_ID, previous.as_deref(), &id).await? {
            return Ok(id);
        }
        // Another first claim won the race. Both must send the same durable ID.
        self.read(KV_CLIENT_ID).await?.filter(|id| id.trim().len() >= 8)
            .ok_or_else(|| "无法保存领取客户端标识".to_string())
    }

    async fn records(&self) -> Result<ClaimedMap, String> {
        decode_records(self.read(KV_CLAIMED_MAP).await?.as_deref())
    }

    async fn save(&self, record: &ClaimedRecord, enrich_only: bool) -> Result<(), String> {
        for _ in 0..8 {
            let previous = self.read(KV_CLAIMED_MAP).await?;
            let mut map = decode_records(previous.as_deref())?;
            let mut saved = record.clone();
            if let Some(existing) = map.get(&saved.campaign_id)
                .and_then(|value| parse_claimed_record(&saved.campaign_id, value))
            {
                if enrich_only && existing.code != saved.code {
                    return Ok(());
                }
                if existing.claimed_at > 0 {
                    saved.claimed_at = existing.claimed_at;
                }
            }
            map.insert(saved.campaign_id.clone(), json!(saved));
            let next = serde_json::to_string(&map).map_err(|_| "兑换码记录编码失败")?;
            if self.compare_and_set(KV_CLAIMED_MAP, previous.as_deref(), &next).await? {
                return Ok(());
            }
        }
        Err("兑换码记录并发更新失败".to_string())
    }
}

fn decode_records(raw: Option<&str>) -> Result<ClaimedMap, String> {
    raw.map_or(Ok(ClaimedMap::new()), |value| {
        serde_json::from_str(value).map_err(|_| "兑换码历史格式无效".to_string())
    })
}

async fn send_website_json(
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> Result<Value, String> {
    let url = format!("{WEBSITE_ORIGIN}{path}");
    let mut last_error = "官网福利服务暂不可用".to_string();
    for (label, target) in update::client::resolve_egress_candidates()? {
        let client = egress::resolved_client(target.proxy(), target.system_proxy(), "", &[])?;
        let mut req = client
            .request(method.clone(), &url)
            .timeout(Duration::from_secs(6))
            .header(reqwest::header::ACCEPT, "application/json")
            .header(reqwest::header::USER_AGENT, "Agent2API-Vouchers/1");
        if let Some(payload) = body.as_ref() {
            req = req.json(payload);
        }
        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                let bytes = match resp.bytes().await {
                    Ok(b) if b.len() <= MAX_RESPONSE_BYTES => b,
                    Ok(_) => return Err("官网福利接口响应过大".into()),
                    Err(err) => {
                        last_error = egress::describe_error_detail(&err);
                        continue;
                    }
                };
                let parsed: Value = serde_json::from_slice(&bytes)
                    .map_err(|_| format!("官网福利接口返回异常（HTTP {}）", status.as_u16()))?;
                if status.is_success() {
                    return Ok(parsed);
                }
                let msg = parsed
                    .get("error")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("官网福利接口返回 HTTP {}", status.as_u16()));
                if status.is_client_error() {
                    return Err(msg);
                }
                last_error = msg;
                logging::verbose("[Vouchers]", &format!("经 {label} 请求失败：{last_error}"));
            }
            Err(err) => {
                last_error = egress::describe_error_detail(&err);
                logging::verbose("[Vouchers]", &format!("经 {label} 请求失败：{last_error}"));
            }
        }
    }
    Err(last_error)
}

/// `GET /api/vouchers/active`：联网拉取官网最新状态并短时内存缓存，减少切页重复请求；
/// 即使离线或当前活动已领完，仍返回本机已领取的历史兑换码列表，方便用户随时在「福利与任务」回看与复制。
pub async fn active(State(state): State<ServerState>) -> Response {
    let Some(store) = VoucherStore::from_state(&state) else {
        return err_response(StatusCode::SERVICE_UNAVAILABLE, "兑换码存储不可用");
    };
    let data = if let Some(cached) = read_cached_active() {
        cached
    } else {
        match send_website_json(reqwest::Method::GET, "/api/vouchers/active", None).await {
            Ok(envelope) => {
                let data = envelope.get("data").cloned().unwrap_or(Value::Null);
                store_cached_active(data.clone(), ACTIVE_CACHE_TTL);
                data
            }
            Err(err) => {
                logging::verbose("[Vouchers]", &format!("拉取福利活动失败（默认不展示）：{err}"));
                store_cached_active(json!({ "active": false }), ACTIVE_ERROR_TTL);
                Value::Null
            }
        }
    };
    let mut records = match store.records().await {
        Ok(records) => records,
        Err(err) => return err_response(StatusCode::SERVICE_UNAVAILABLE, err),
    };
    let is_active = data.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
    if !is_active {
        let history = claimed_history(&records);
        return no_store(ok_json(json!({
            "active": false,
            "history": history,
        })));
    }
    let campaign = data.get("campaign").cloned().unwrap_or(Value::Null);
    let campaign_id = str_field(&campaign, "id");
    let mut claimed: Option<ClaimedRecord> = None;
    if !campaign_id.is_empty() {
        if let Some(raw) = records.get(&campaign_id) {
            if let Some(mut rec) = parse_claimed_record(&campaign_id, raw) {
                if enrich_record_from_campaign(&mut rec, &campaign) {
                    if let Err(err) = store.save(&rec, true).await {
                        logging::log("[Vouchers]", &err);
                    }
                    records.insert(campaign_id.clone(), json!(rec));
                }
                claimed = Some(rec);
            }
        }
    }
    let history = claimed_history(&records);
    no_store(ok_json(json!({
        "active": true,
        "campaign": campaign,
        "claimed": claimed,
        "history": history,
    })))
}

/// `POST /api/vouchers/claim`：向官网实时领取 1 个兑换码并扣减后台库存，成功后持久化到本地 kv 方便回看。
pub async fn claim(
    State(state): State<ServerState>,
    body: Option<Json<ClaimRequestBody>>,
) -> Response {
    let campaign_id = body
        .map(|Json(b)| b.campaign_id.trim().to_string())
        .unwrap_or_default();
    let cached_campaign = read_cached_active().and_then(|val| val.get("campaign").cloned());
    let Some(store) = VoucherStore::from_state(&state) else {
        return err_response(StatusCode::SERVICE_UNAVAILABLE, "兑换码存储不可用");
    };
    let client_id = match store.client_id().await {
        Ok(id) => id,
        Err(err) => return err_response(StatusCode::SERVICE_UNAVAILABLE, err),
    };
    let records = match store.records().await {
        Ok(records) => records,
        Err(err) => return err_response(StatusCode::SERVICE_UNAVAILABLE, err),
    };
    let payload = json!({
        "clientId": client_id,
        "campaignId": campaign_id,
    });
    let envelope = match send_website_json(reqwest::Method::POST, "/api/vouchers/claim", Some(payload)).await {
        Ok(val) => val,
        Err(err) => return err_response(StatusCode::BAD_GATEWAY, err),
    };
    invalidate_cached_active();
    let mut data = envelope.get("data").cloned().unwrap_or(Value::Null);
    let claimed = data.get("claimed").and_then(|v| v.as_bool()).unwrap_or(false);
    if claimed {
        let code = data.get("code").and_then(|v| v.as_str()).unwrap_or("").trim();
        let cid = data.get("campaignId").and_then(|v| v.as_str()).unwrap_or(&campaign_id).trim();
        let invite_url = data.get("inviteUrl").and_then(|v| v.as_str()).unwrap_or("").trim();
        if !code.is_empty() && !cid.is_empty() {
            let existing = records
                .get(cid)
                .and_then(|raw| parse_claimed_record(cid, raw));
            let claimed_at = existing
                .as_ref()
                .map(|r| r.claimed_at)
                .filter(|ts| *ts > 0)
                .unwrap_or_else(logging::now_ms);
            let mut record = ClaimedRecord {
                campaign_id: cid.to_string(),
                code: code.to_string(),
                invite_url: invite_url.to_string(),
                claimed_at,
                sponsor_name: existing.as_ref().map(|r| r.sponsor_name.clone()).unwrap_or_default(),
                headline: existing.as_ref().map(|r| r.headline.clone()).unwrap_or_default(),
                description: existing.as_ref().map(|r| r.description.clone()).unwrap_or_default(),
                image_url: existing.as_ref().map(|r| r.image_url.clone()).unwrap_or_default(),
                image_dark_url: existing.as_ref().map(|r| r.image_dark_url.clone()).unwrap_or_default(),
            };
            if let Some(ref camp) = cached_campaign {
                enrich_record_from_campaign(&mut record, camp);
            }
            // The remote claim has already succeeded. Return its code even
            // when a local write fails, so the user can still copy the result.
            let saved = store.save(&record, false).await;
            if let Some(obj) = data.as_object_mut() {
                if let Err(err) = saved {
                    logging::log("[Vouchers]", &err);
                    obj.insert("historySaveFailed".to_string(), Value::Bool(true));
                }
                obj.insert("claimedAt".to_string(), json!(record.claimed_at));
            }
        }
    }
    no_store(ok_json(data))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrich_backfills_legacy_claimed_record() {
        let legacy = json!({
            "code": "ee0324b47f00cf52100804645e59aaff",
            "inviteUrl": "https://beichenapi.com/register?aff=QWJJYF7PT8SY",
            "claimedAt": 1766733000000_i64
        });
        let mut rec = parse_claimed_record("beichen-default", &legacy).expect("valid legacy record");
        assert_eq!(rec.campaign_id, "beichen-default");
        assert!(rec.sponsor_name.is_empty());

        let campaign = json!({
            "id": "beichen-default",
            "sponsorName": "北辰 API",
            "headline": "限时送体验额度",
            "description": "领取后去兑换",
            "inviteUrl": "https://beichenapi.com/register?aff=QWJJYF7PT8SY",
            "imageUrl": "https://agent2api.dev/ad-assets/beichen.png",
            "imageDarkUrl": ""
        });
        assert!(enrich_record_from_campaign(&mut rec, &campaign));
        assert_eq!(rec.sponsor_name, "北辰 API");
        assert_eq!(rec.headline, "限时送体验额度");
        assert_eq!(rec.image_url, "https://agent2api.dev/ad-assets/beichen.png");
        assert!(!enrich_record_from_campaign(&mut rec, &campaign));
    }

    #[tokio::test]
    async fn read_claimed_history_sorts_newest_first() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Db::open(&dir.path().join("agent2api.db")).expect("open test db");
        let store = VoucherStore::Sqlite(&db);
        store.save(
            &ClaimedRecord {
                campaign_id: "old-camp".into(),
                code: "OLD-CODE".into(),
                invite_url: "https://example.com/old".into(),
                claimed_at: 1000,
                sponsor_name: "旧活动".into(),
                headline: "旧标题".into(),
                ..Default::default()
            }, false,
        ).await.unwrap();
        store.save(
            &ClaimedRecord {
                campaign_id: "new-camp".into(),
                code: "NEW-CODE".into(),
                invite_url: "https://example.com/new".into(),
                claimed_at: 2000,
                sponsor_name: "北辰 API".into(),
                headline: "限时送体验额度".into(),
                ..Default::default()
            }, false,
        ).await.unwrap();
        let history = claimed_history(&store.records().await.unwrap());
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].campaign_id, "new-camp");
        assert_eq!(history[1].campaign_id, "old-camp");
    }

    #[cfg(feature = "postgres-backend")]
    #[tokio::test]
    #[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
    async fn postgres_voucher_identity_and_concurrent_history_survive_reopen() -> Result<(), String> {
        use crate::server::db::postgres::PostgresStore;
        let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("disposable PG fixture");
        let db = PostgresStore::connect(&url).await?;
        let store = VoucherStore::Postgres(&db);
        let (first, second) = tokio::try_join!(store.client_id(), store.client_id())?;
        assert_eq!(first, second);
        let a = ClaimedRecord { campaign_id: "first".into(), code: "A".into(), claimed_at: 1, ..Default::default() };
        let b = ClaimedRecord { campaign_id: "second".into(), code: "B".into(), claimed_at: 2, ..Default::default() };
        tokio::try_join!(store.save(&a, false), store.save(&b, false))?;
        let reopened = PostgresStore::connect(&url).await?;
        let store = VoucherStore::Postgres(&reopened);
        assert_eq!(store.client_id().await?, first);
        let records = store.records().await?;
        assert_eq!(records["first"]["code"], "A");
        assert_eq!(records["second"]["code"], "B");
        Ok(())
    }
}
