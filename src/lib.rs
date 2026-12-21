//! デジタコの運行 CSV のアップロード・分割の Worker (Refs ippoan/rust-alc-api#725)。crates/alc-dtako-upload の口
//! (`tenant_router`、axum) を workers-rs (`http` / `axum` feature) に載せる。型は ippoan/alc-vein-worker と同じ。
//! DB への経路 (staging = Workers VPC の先の PgBouncer、本番 = Hyperdrive) は [`db::connect`] の 1 か所で出し分ける。
//! monolith と同じく `/api` 付きでも受ける。
//!
//! 口は 53 本 (日報・ETC利用明細書の PDF の置き場の 3 口 (`alc_dtako_upload::print_docs`。DB は使わず R2 だけ)、車両の現在地のログの退避の書き戻しの `POST /internal/archive/restore` (W9)、車両のエラーの起票の 5 口 (W5c-5、`alc_dtako_upload::tickets`)、拘束時間の帳票の 4 口 (W5c-3・W5c-4、`alc_dtako_upload::restraint`)、DVR の `.vdf` の読み返しの `GET /dvr/file`、Y時間 export の 2 口 (W5c-2、`alc_dtako_upload::ytime`)、画面向けの読み取りと分類の更新の 21 口 (W5c-1、`alc_dtako_upload::screen`。運行の一覧と CSV は内部用の別名 `GET /internal/operations`・`GET /internal/operations/{unko_no}/csv/{csv_type}` も)、勤怠向けの読み取りの `GET /dtako/events`・`GET /dtako/events/etags`、機械の取り込みの `POST /dtako-logs/bulk`・`POST /dvr/notifications`・`POST /dvr/files/{id}` と `POST /recalculate-pending` を含む): `POST /upload` (zip の取り込み)・`POST /internal/rerun/{upload_id}` (やり直し)・`POST /split-csv/{upload_id}` (分割 1 件)・
//! `POST /split-csv-all` (一括分割)・`POST /recalculate` (月の全員の再計算)・`POST /recalculate-driver`・`POST /recalculate-drivers`
//! (乗務員ごとの再計算) と、履歴の読み取りの `GET /uploads`・`GET /internal/pending`・
//! `GET /internal/download/{upload_id}`。
//! 口と流れは crates/alc-dtako-upload に在り、
//! ここが足すのは DB の接続・R2 の binding ([`r2`])・ログの出し先だけ。
//!
//! **この Worker は JWT を検証せず、auth-worker が付け直した tenant ヘッダーを信頼する**
//! (`alc_core_wasm::require_tenant_header`)。本番の到達経路は auth-worker からの Service Binding
//! だけで、`workers_dev` / `preview_urls` / `routes` を持たない (wrangler.toml と
//! scripts/check-exposure.sh が保証する。ippoan/rust-alc-api#556 と同じ穴を開けないため)。
//! staging だけはテストから叩くため `workers_dev = true` で、その workers.dev は Cloudflare Access で
//! 保護する (Access を通らないリクエストは Worker に届かない。README 参照)。
//!
//! 定時実行 (`scheduled`、wrangler.toml の `[triggers]`。本番だけ) は、車両の現在地のログの退避
//! ([`alc_dtako_upload::logs_archive::run`]。rust-alc-api の archive Job を移したもの、W9)。ログは件数だけ。

mod db;
mod r2;
mod tcp;

use std::sync::Arc;

use alc_core_wasm::require_tenant_header;
use alc_dtako_upload::logs_archive;
use alc_dtako_upload::routes::{tenant_router, DtakoState};
use alc_dtako_upload::split::{LogLevel, LogSink};
use alc_dtako_upload::timing::Clock;
use axum::body::Body;
use axum::http::{HeaderValue, Response, StatusCode};
use axum::{middleware, Router};
use futures_util::lock::Mutex;
use tower_service::Service;
use worker::{
    console_error, console_log, console_warn, event, Context, Date, Env, HttpRequest, Result,
    ScheduleContext, ScheduledEvent, WorkerVersionMetadata,
};

use crate::r2::{R2Store, WorkerSleeper};

/// R2 の binding (wrangler.toml の `[[r2_buckets]]`。本番と staging で別の bucket)
const DTAKO_R2_BINDING: &str = "DTAKO_R2";

/// ランタイムの時計 (取り込みの口が、段ごとの所要を測るのに使う)。
struct WorkerClock;

impl Clock for WorkerClock {
    fn now_ms(&self) -> u64 {
        Date::now().as_millis()
    }
}

/// 口は素と `/api` の nest の両方に出す (auth-worker の proxy は `/api/…` を転送する)。
/// どの route にも当たらない path の fallback にも tenant の layer が掛かる (ヘッダー無しは 401)。
fn router(state: DtakoState) -> Router {
    let dtako = tenant_router()
        .layer(middleware::from_fn(require_tenant_header))
        .with_state(state);
    Router::new().merge(dtako.clone()).nest("/api", dtako)
}

/// 口のログの出し先 (Workers のログ)。口が渡す文は、段の名前・kind・件数まで (識別子を含まない)
fn log_sink() -> LogSink {
    Arc::new(|level, message| match level {
        LogLevel::Warn => console_warn!("dtako: {message}"),
        LogLevel::Error => console_error!("dtako: {message}"),
    })
}

fn error_response(status: StatusCode, code: &str) -> Response<Body> {
    let mut resp = Response::new(Body::from(format!(r#"{{"error":"{code}"}}"#)));
    *resp.status_mut() = status;
    resp
}

#[event(fetch)]
async fn fetch(req: HttpRequest, env: Env, _ctx: Context) -> Result<Response<Body>> {
    let started = Date::now().as_millis();
    // 全リクエストで routing の前に繋ぐ (ippoan/alc-vein-worker と同じ)
    let pg = match db::connect(&env).await {
        Ok(c) => c,
        Err(db::ConnectError::NotConfigured) => {
            console_error!("dtako: {}", db::ConnectError::NotConfigured);
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "database_not_configured",
            ));
        }
        Err(e) => {
            console_error!("dtako: {e}");
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ));
        }
    };
    let connect_ms = Date::now().as_millis() - started;
    let bucket = match env.bucket(DTAKO_R2_BINDING) {
        Ok(b) => b,
        Err(_) => {
            console_error!("dtako: no {DTAKO_R2_BINDING} binding");
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ));
        }
    };
    let state = DtakoState {
        pg: Arc::new(Mutex::new(pg)),
        store: Arc::new(R2Store::new(bucket)),
        sleeper: Arc::new(WorkerSleeper),
        clock: Arc::new(WorkerClock),
        log: log_sink(),
    };
    let mut resp = match router(state).call(req).await {
        Ok(r) => r,
        Err(e) => match e {},
    };
    // 測定用: 接続に掛かった時間。口が段ごとの所要を載せていれば、その前に足す (どちらも名前と数字だけ)
    let stages = resp.headers().get("server-timing");
    let timing = match stages.and_then(|v| v.to_str().ok()) {
        Some(stages) => format!("connect;dur={connect_ms}, {stages}"),
        None => format!("connect;dur={connect_ms}"),
    };
    if let Ok(v) = HeaderValue::from_str(&timing) {
        resp.headers_mut().insert("server-timing", v);
    }
    // どの版が応えたかを応答ヘッダーで分かるようにする (ippoan/rust-alc-api#697)。binding が取れなければ何も付けない
    if let Ok(meta) = env.get_binding::<WorkerVersionMetadata>("CF_VERSION_METADATA") {
        if let Ok(v) = HeaderValue::from_str(&meta.id()) {
            resp.headers_mut().insert("x-worker-version", v);
        }
        let tag = meta.tag();
        if !tag.is_empty() {
            if let Ok(v) = HeaderValue::from_str(&tag) {
                resp.headers_mut().insert("x-worker-tag", v);
            }
        }
    }
    Ok(resp)
}

/// 定時実行 (本番だけ。wrangler.toml の `[triggers]`): 車両の現在地のログの退避 ([`alc_dtako_upload::logs_archive::run`])。
/// DB と R2 の経路は fetch と同じ。時刻は予定の時刻 (`event.schedule()`) を使う
#[event(scheduled)]
async fn scheduled(event: ScheduledEvent, env: Env, _ctx: ScheduleContext) {
    let mut pg = match db::connect(&env).await {
        Ok(c) => c,
        Err(e) => {
            console_error!("dtako: scheduled {e}");
            return;
        }
    };
    let Ok(bucket) = env.bucket(DTAKO_R2_BINDING) else {
        console_error!("dtako: scheduled no {DTAKO_R2_BINDING} binding");
        return;
    };
    let Some(now) = chrono::DateTime::from_timestamp_millis(event.schedule() as i64) else {
        console_error!("dtako: scheduled no time");
        return;
    };
    let store = R2Store::new(bucket);
    let log = log_sink();
    if let Some(summary) = logs_archive::run(&mut pg, &store, &log, now).await {
        console_log!("dtako: {}", summary.line());
    }
}
