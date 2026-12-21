//! 日報・ETC利用明細書の PDF の置き場と口 (Refs ippoan/alc-app#1191)。DB は使わず、保存先 (R2) だけに置く。
//!
//! - `POST /dtako/print-docs` (JSON) → 運行 1 件 × 種類 1 つの PDF を置く。dtako-scraper-relay の定時実行が theearth から取り、
//!   auth-worker の RPC で送ってくる。同じ key は上書き。置く前に [`crate::pdf_flate::repair_truncated_flate`] で終端の欠けた
//!   FlateDecode stream を直す
//! - `GET /dtako/print-docs/recent?minutes=N` → 直近 N 分 (既定 60、1〜10080 = 7 日) に読み取った運行を、運行NO ごとに種類を束ねて返す
//!   (読取日時の新しい順)。窓の始まり (今 − N 分) の JST の日付から今日までの各日の prefix (7 日なら最大 8 日分) を、
//!   customMetadata 付きで今日から順に LIST するだけで、object を 1 件ずつ読まない
//! - `GET /dtako/print-docs/{unko_no}/{kind}` → PDF を返す (今日から 7 日前までの prefix を順に探す。無ければ 404)。
//!   返す前にも終端の欠けた FlateDecode stream を直す (取り込み口で直す前に置いた PDF のため。正常な PDF はバイト列のまま)
//!
//! key は `print-docs/{tenant_id}/{YYYY-MM-DD (読取日 JST)}/{unko_no}/{kind}.pdf`、付随の値は R2 の customMetadata
//! (`read_at`・`vehicle_cd`・`vehicle_name`・`registration_number`・`branch_cd`)。保存期間 (7 日) は R2 の lifecycle が持ち、
//! ここからは消さない。今の時刻は [`crate::timing::Clock`] (worker ではエポックからのミリ秒) から取る。
//!
//! **ログ・応答の本文に key・運行NO・テナント ID・入力の値を出さない** (失敗は固定の語だけ)。

use std::collections::BTreeMap;

use alc_core_wasm::TenantId;
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use base64::Engine as _;
use chrono::{DateTime, Days, FixedOffset, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::routes::DtakoState;
use crate::split::LogLevel;
use crate::store::StoreError;

/// key の先頭 (R2 の lifecycle の prefix と同じ)。
pub const KEY_PREFIX: &str = "print-docs/";

/// 受ける種類 (`kinds` の並びもこの順)。
pub const KINDS: [&str; 2] = ["daily", "etc"];

/// デコード後の PDF の上限 (20MB)。
pub const MAX_PDF_BYTES: usize = 20 * 1024 * 1024;

/// `POST /dtako/print-docs` の body の上限 (base64 で 4/3 倍になった PDF + JSON の残り)。
pub const BODY_LIMIT: usize = MAX_PDF_BYTES / 3 * 4 + 64 * 1024;

/// 運行NO の桁数の上限 (key の部品になる)。
pub const MAX_UNKO_NO_LEN: usize = 32;

/// 付随の値 (車輌CD・車輌名・登録番号・営業所CD) の文字数の上限。R2 の customMetadata は合計 2KB までなので、
/// 日本語 (3 バイト) で 4 つ埋めても収まる値にする。
pub const MAX_TEXT_FIELD_LEN: usize = 64;

/// 直近 N 分の既定と上限。
pub const DEFAULT_RECENT_MINUTES: i64 = 60;
pub const MAX_RECENT_MINUTES: i64 = 10080;

/// PDF を探しに行く日数 (今日 + 遡る 7 日)。
pub const LOOKBACK_DAYS: u64 = 7;

pub fn router() -> Router<DtakoState> {
    Router::new()
        .route(
            "/dtako/print-docs",
            post(create).layer(DefaultBodyLimit::max(BODY_LIMIT)),
        )
        .route("/dtako/print-docs/recent", get(recent))
        .route("/dtako/print-docs/{unko_no}/{kind}", get(one))
}

/// `POST /dtako/print-docs` の body (relay との約束の形)。
#[derive(Debug, Clone, Deserialize)]
pub struct PrintDocCreate {
    pub unko_no: String,
    pub kind: String,
    /// RFC 3339 (relay は `+09:00` で送る)
    pub read_at: String,
    pub vehicle_cd: String,
    pub vehicle_name: String,
    pub registration_number: Option<String>,
    pub branch_cd: String,
    pub pdf_base64: String,
}

/// `GET /dtako/print-docs/recent` の 1 件。**field の順 = 本文のキーの順**。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecentDoc {
    pub unko_no: String,
    pub read_at: String,
    pub vehicle_cd: String,
    pub vehicle_name: String,
    pub registration_number: Option<String>,
    pub branch_cd: String,
    pub kinds: Vec<&'static str>,
}

#[derive(Debug, Deserialize)]
pub struct RecentQuery {
    pub minutes: Option<i64>,
}

fn jst() -> FixedOffset {
    FixedOffset::east_opt(9 * 3600).unwrap()
}

/// 今 (時計の値をエポックからのミリ秒として読む)。
fn now(state: &DtakoState) -> DateTime<Utc> {
    let ms = i64::try_from(state.clock.now_ms()).unwrap_or(i64::MAX);
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

/// 今日 (JST) の日付。
fn today_jst(state: &DtakoState) -> NaiveDate {
    now(state).with_timezone(&jst()).date_naive()
}

/// 日付の prefix (`print-docs/{tenant}/{YYYY-MM-DD}/`)。
fn day_prefix(tenant_id: Uuid, date: NaiveDate) -> String {
    format!("{KEY_PREFIX}{tenant_id}/{}/", date.format("%Y-%m-%d"))
}

/// PDF 1 件の key。
pub fn key(tenant_id: Uuid, date: NaiveDate, unko_no: &str, kind: &str) -> String {
    format!("{}{unko_no}/{kind}.pdf", day_prefix(tenant_id, date))
}

fn valid_unko_no(v: &str) -> bool {
    !v.is_empty() && v.len() <= MAX_UNKO_NO_LEN && v.chars().all(|c| c.is_ascii_digit())
}

/// 種類の名前を `'static` な語にする (知らない種類は `None`)。
fn kind_of(v: &str) -> Option<&'static str> {
    KINDS.into_iter().find(|k| *k == v)
}

fn valid_text(v: &str) -> bool {
    v.chars().count() <= MAX_TEXT_FIELD_LEN
}

/// 検査を通った body (保存先に置く形)。
struct Valid {
    key_date: NaiveDate,
    kind: &'static str,
    metadata: BTreeMap<String, String>,
    pdf: Vec<u8>,
}

/// body の検査。失敗は固定の語 (どの欄か) だけを返す。
fn validate(body: PrintDocCreate) -> Result<(String, Valid), &'static str> {
    if !valid_unko_no(&body.unko_no) {
        return Err("unko_no");
    }
    let kind = kind_of(&body.kind).ok_or("kind")?;
    let read_at = DateTime::parse_from_rfc3339(&body.read_at).map_err(|_| "read_at")?;
    let read_at = read_at.with_timezone(&jst());
    let registration_number = body.registration_number.filter(|v| !v.is_empty());
    let texts = [
        Some(&body.vehicle_cd),
        Some(&body.vehicle_name),
        Some(&body.branch_cd),
        registration_number.as_ref(),
    ];
    if !texts.into_iter().flatten().all(|v| valid_text(v)) {
        return Err("text_too_long");
    }
    let pdf = base64::engine::general_purpose::STANDARD
        .decode(body.pdf_base64.as_bytes())
        .map_err(|_| "pdf_base64")?;
    if pdf.len() > MAX_PDF_BYTES {
        return Err("pdf_too_large");
    }
    if !pdf.starts_with(b"%PDF") {
        return Err("pdf_base64");
    }
    // 終端の欠けた FlateDecode stream を直してから置く (上限の検査は直す前のバイト列で済ませてある)
    let pdf = crate::pdf_flate::repair_truncated_flate(pdf);
    let mut metadata = BTreeMap::new();
    let read_at_text = read_at.to_rfc3339_opts(SecondsFormat::AutoSi, false);
    metadata.insert("read_at".to_owned(), read_at_text);
    metadata.insert("vehicle_cd".to_owned(), body.vehicle_cd);
    metadata.insert("vehicle_name".to_owned(), body.vehicle_name);
    if let Some(v) = registration_number {
        metadata.insert("registration_number".to_owned(), v);
    }
    metadata.insert("branch_cd".to_owned(), body.branch_cd);
    let valid = Valid {
        key_date: read_at.date_naive(),
        kind,
        metadata,
        pdf,
    };
    Ok((body.unko_no, valid))
}

type ApiError = (StatusCode, Json<Value>);

fn bad_request(reason: &'static str) -> ApiError {
    let body = json!({ "error": "bad_request", "reason": reason });
    (StatusCode::BAD_REQUEST, Json(body))
}

/// こちら側の失敗 (500)。原因は `log` に段の名前だけを出す (key・運行NO は出さない)。
fn internal_error(state: &DtakoState, what: &str, e: StoreError) -> ApiError {
    (state.log)(LogLevel::Error, &format!("print-docs {what} failed: {e}"));
    let body = json!({ "error": "internal_error" });
    (StatusCode::INTERNAL_SERVER_ERROR, Json(body))
}

async fn create(
    State(state): State<DtakoState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let body: PrintDocCreate = serde_json::from_slice(&body).map_err(|_| bad_request("body"))?;
    let (unko_no, valid) = validate(body).map_err(bad_request)?;
    let key = key(tenant_id, valid.key_date, &unko_no, valid.kind);
    let put = state
        .store
        .put_with_metadata(&key, valid.pdf, "application/pdf", valid.metadata);
    put.await.map_err(|e| internal_error(&state, "put", e))?;
    Ok(Json(json!({ "ok": true })))
}

/// LIST の 1 件を、直近の 1 件 (種類 1 つ) に読む。key・metadata の形が違うもの、`cutoff` より前のものは `None`。
fn read_listed(
    rest: &str,
    metadata: &BTreeMap<String, String>,
    cutoff: DateTime<Utc>,
) -> Option<(DateTime<FixedOffset>, RecentDoc)> {
    let (unko_no, file) = rest.split_once('/')?;
    let kind = kind_of(file.strip_suffix(".pdf")?)?;
    let text = |name: &str| metadata.get(name).cloned();
    let read_at_text = text("read_at")?;
    let read_at = DateTime::parse_from_rfc3339(&read_at_text).ok()?;
    if read_at < cutoff || !valid_unko_no(unko_no) {
        return None;
    }
    let doc = RecentDoc {
        unko_no: unko_no.to_owned(),
        read_at: read_at_text,
        vehicle_cd: text("vehicle_cd").unwrap_or_default(),
        vehicle_name: text("vehicle_name").unwrap_or_default(),
        registration_number: text("registration_number"),
        branch_cd: text("branch_cd").unwrap_or_default(),
        kinds: vec![kind],
    };
    Some((read_at, doc))
}

async fn recent(
    State(state): State<DtakoState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    query: Result<Query<RecentQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Ok(Query(query)) = query else {
        return Err(bad_request("minutes"));
    };
    let minutes = query.minutes.unwrap_or(DEFAULT_RECENT_MINUTES);
    if !(1..=MAX_RECENT_MINUTES).contains(&minutes) {
        return Err(bad_request("minutes"));
    }
    let now = now(&state);
    let cutoff = now - chrono::Duration::minutes(minutes);
    let today = now.with_timezone(&jst()).date_naive();
    // 運行NO → (いちばん新しい読取日時, 1 件)
    let mut docs: BTreeMap<String, (DateTime<FixedOffset>, RecentDoc)> = BTreeMap::new();
    // 窓の始まりの JST の日付から今日までの各日 (今日から古い日へ)
    let first = cutoff.with_timezone(&jst()).date_naive();
    let mut date = today;
    while date >= first {
        let prefix = day_prefix(tenant_id, date);
        let listed = state.store.list_with_metadata(&prefix).await;
        let listed = listed.map_err(|e| internal_error(&state, "list", e))?;
        for object in listed {
            let rest = object.key.strip_prefix(&prefix).unwrap_or_default();
            let Some((read_at, doc)) = read_listed(rest, &object.metadata, cutoff) else {
                continue;
            };
            let Some((latest, merged)) = docs.get_mut(&doc.unko_no) else {
                docs.insert(doc.unko_no.clone(), (read_at, doc));
                continue;
            };
            if !merged.kinds.contains(&doc.kinds[0]) {
                merged.kinds.push(doc.kinds[0]);
            }
            if read_at > *latest {
                *latest = read_at;
                let kinds = std::mem::take(&mut merged.kinds);
                *merged = RecentDoc { kinds, ..doc };
            }
        }
        date = date - Days::new(1);
    }
    let mut docs: Vec<(DateTime<FixedOffset>, RecentDoc)> = docs.into_values().collect();
    docs.sort_by(|(a, x), (b, y)| b.cmp(a).then_with(|| x.unko_no.cmp(&y.unko_no)));
    let docs: Vec<RecentDoc> = docs
        .into_iter()
        .map(|(_, mut doc)| {
            doc.kinds.sort_by_key(|k| KINDS.iter().position(|x| x == k));
            doc
        })
        .collect();
    Ok(Json(json!({ "docs": docs })))
}

async fn one(
    State(state): State<DtakoState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path((unko_no, kind)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let Some(kind) = kind_of(&kind).filter(|_| valid_unko_no(&unko_no)) else {
        return Err(bad_request("path"));
    };
    let today = today_jst(&state);
    for back in 0..=LOOKBACK_DAYS {
        let key = key(tenant_id, today - Days::new(back), &unko_no, kind);
        let got = state.store.get(&key).await;
        let got = got.map_err(|e| internal_error(&state, "read", e))?;
        if let Some(bytes) = got {
            let headers = [
                (CONTENT_TYPE, "application/pdf"),
                (CACHE_CONTROL, "no-store"),
            ];
            // 取り込み口より前に置いた PDF も、刷るときには直った形で出す (正常な PDF はバイト列のまま)
            let bytes = crate::pdf_flate::repair_truncated_flate(bytes);
            return Ok((headers, bytes).into_response());
        }
    }
    let body = json!({ "error": "not_found" });
    Err((StatusCode::NOT_FOUND, Json(body)))
}
