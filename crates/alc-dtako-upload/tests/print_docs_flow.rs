//! 日報・ETC利用明細書の PDF の置き場の口 (`POST /dtako/print-docs`・`GET /dtako/print-docs/recent`・
//! `GET /dtako/print-docs/{unko_no}/{kind}`、Refs ippoan/alc-app#1191) を、口から偽の保存先まで通して確かめる (native)。
//!
//! この口は DB を使わないが、口の State が接続を持つので組み込みの PostgreSQL (`embedded/mod.rs`) を起こす。
//! 保存先・待ち・ログは偽物 (`fakes/mod.rs`)、時計はテストが決めた時刻で止まった偽物。
//! 運行NO・車両・PDF の中身は作り物。テナント ID はテストごとの乱数。

// 共用の土台・偽物のうち、このファイルが使わないものが在る
#[allow(dead_code)]
mod embedded;
#[allow(dead_code)]
mod fakes;

use std::io::Write as _;
use std::sync::Arc;

use alc_core_wasm::TenantId;
use alc_dtako_upload::pdf_flate::{repair_truncated_flate, repair_with_limits};
use alc_dtako_upload::print_docs::MAX_PDF_BYTES;
use alc_dtako_upload::routes::{tenant_router, DtakoState};
use alc_dtako_upload::split::LogLevel;
use alc_dtako_upload::timing::Clock;
use alc_worker_db::PgClient;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::{Extension, Router};
use base64::Engine as _;
use chrono::DateTime;
use embedded::{Embedded, Held, APP_ROLE};
use fakes::{FakeSleeper, FakeStore, Logs};
use flate2::write::ZlibEncoder;
use flate2::{Compression, Decompress, FlushDecompress, Status};
use futures_util::lock::Mutex;
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

/// 止まった時計 (エポックからのミリ秒)。
struct FixedClock(u64);

impl Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

/// テストの「今」= 2026-12-21 10:00 (JST)。
const NOW: &str = "2026-12-21T10:00:00+09:00";

fn now_ms() -> u64 {
    let now = DateTime::parse_from_rfc3339(NOW).unwrap();
    u64::try_from(now.timestamp_millis()).unwrap()
}

/// テスト 1 本ぶんの土台: DB (口の State が要る接続 1 本)・偽の保存先・溜めるログ。
struct Ctx {
    db: Embedded,
    pg: Held<Arc<Mutex<PgClient>>>,
    store: Arc<FakeStore>,
    logs: Logs,
}

impl Ctx {
    async fn start() -> Self {
        let db = Embedded::start().await;
        let pg = db.shared(APP_ROLE).await;
        Self {
            db,
            pg,
            store: Arc::new(FakeStore::default()),
            logs: Logs::default(),
        }
    }

    fn app(&self, tenant_id: Uuid) -> Router {
        let state = DtakoState {
            pg: self.pg.inner.clone(),
            store: self.store.clone(),
            sleeper: Arc::new(FakeSleeper::default()),
            clock: Arc::new(FixedClock(now_ms())),
            log: self.logs.sink(),
        };
        tenant_router()
            .with_state(state)
            .layer(Extension(TenantId(tenant_id)))
    }

    async fn send(&self, tenant_id: Uuid, req: Request<Body>) -> (StatusCode, Vec<u8>, String) {
        let res = self.app(tenant_id).oneshot(req).await.unwrap();
        let status = res.status();
        let content_type = res
            .headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX).await;
        (status, bytes.unwrap().to_vec(), content_type)
    }

    async fn post_raw(&self, tenant_id: Uuid, body: String) -> (StatusCode, Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/dtako/print-docs")
            .body(Body::from(body))
            .unwrap();
        let (status, bytes, _) = self.send(tenant_id, req).await;
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn post(&self, tenant_id: Uuid, body: &Value) -> (StatusCode, Value) {
        self.post_raw(tenant_id, body.to_string()).await
    }

    async fn get(&self, tenant_id: Uuid, path: &str) -> (StatusCode, Vec<u8>, String) {
        let req = Request::builder().uri(path).body(Body::empty()).unwrap();
        self.send(tenant_id, req).await
    }

    async fn get_json(&self, tenant_id: Uuid, path: &str) -> (StatusCode, Value) {
        let (status, bytes, _) = self.get(tenant_id, path).await;
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn last_log(&self) -> (LogLevel, String) {
        self.logs.all().last().cloned().unwrap()
    }

    /// 口の接続を閉じ切ってから DB を止める。
    async fn finish(self) {
        self.pg.close().await;
        self.db.shutdown();
    }
}

fn pdf(tail: &[u8]) -> Vec<u8> {
    [b"%PDF-1.7\n".as_slice(), tail].concat()
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// relay が送る body (約束の形)。
fn body(unko_no: &str, kind: &str, read_at: &str, pdf_bytes: &[u8]) -> Value {
    json!({
        "unko_no": unko_no,
        "kind": kind,
        "read_at": read_at,
        "vehicle_cd": "1001",
        "vehicle_name": "テスト号",
        "registration_number": "品川 100 あ 12-34",
        "branch_cd": "01",
        "pdf_base64": b64(pdf_bytes),
    })
}

fn key(tenant_id: Uuid, date: &str, unko_no: &str, kind: &str) -> String {
    format!("print-docs/{tenant_id}/{date}/{unko_no}/{kind}.pdf")
}

fn bad(reason: &str) -> Value {
    json!({ "error": "bad_request", "reason": reason })
}

/// 置く: key は読取日 (JST) で決まり、付随の値は customMetadata に入る (read_at は JST の RFC 3339 に揃える)。
/// 登録番号の空文字は入れない (null 扱い)。同じ key は中身も metadata も上書き。
#[tokio::test(flavor = "multi_thread")]
async fn post_stores_the_pdf_with_metadata() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();

    // UTC で 12-20 15:30 = JST で 12-21 00:30 (読取日は JST の 12-21)
    let first = body("1234567", "daily", "2026-12-20T15:30:00Z", &pdf(b"one"));
    let (status, res) = ctx.post(t, &first).await;
    assert_eq!((status, res), (StatusCode::OK, json!({ "ok": true })));
    let k = key(t, "2026-12-21", "1234567", "daily");
    let (bytes, content_type) = ctx.store.object(&k).unwrap();
    assert_eq!(
        (bytes, content_type.as_str()),
        (pdf(b"one"), "application/pdf")
    );
    let meta = ctx.store.metadata(&k);
    let expected = [
        ("branch_cd", "01"),
        ("read_at", "2026-12-21T00:30:00+09:00"),
        ("registration_number", "品川 100 あ 12-34"),
        ("vehicle_cd", "1001"),
        ("vehicle_name", "テスト号"),
    ];
    let expected = expected.map(|(k, v)| (k.to_owned(), v.to_owned()));
    assert_eq!(meta, expected.into_iter().collect());

    let mut second = body(
        "1234567",
        "daily",
        "2026-12-21T09:00:00+09:00",
        &pdf(b"two"),
    );
    second["registration_number"] = json!("");
    let (status, _) = ctx.post(t, &second).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ctx.store.object(&k).unwrap().0, pdf(b"two"));
    let meta = ctx.store.metadata(&k);
    assert_eq!(meta.get("registration_number"), None);
    assert_eq!(meta["read_at"], "2026-12-21T09:00:00+09:00");

    let mut third = body("1234567", "etc", "2026-12-21T09:00:00+09:00", &pdf(b"etc"));
    third["registration_number"] = Value::Null;
    let (status, _) = ctx.post(t, &third).await;
    assert_eq!(status, StatusCode::OK);
    let etc = key(t, "2026-12-21", "1234567", "etc");
    assert_eq!(ctx.store.metadata(&etc).get("registration_number"), None);
    assert_eq!(ctx.store.objects().len(), 2);
    assert!(ctx.logs.all().is_empty());
    ctx.finish().await;
}

/// 検査: どの欄で落ちたかを固定の語で返し、保存先に触らない。保存先が書けない = 500 (ログは段の名前だけ)。
#[tokio::test(flavor = "multi_thread")]
async fn post_rejects_bad_input_without_storing() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let read_at = "2026-12-21T09:00:00+09:00";
    let ok = || body("1234567", "daily", read_at, &pdf(b"x"));

    let (status, res) = ctx.post_raw(t, "not json".to_owned()).await;
    assert_eq!((status, res), (StatusCode::BAD_REQUEST, bad("body")));

    let long = "あ".repeat(65);
    let too_large = b64(&pdf(&vec![0u8; MAX_PDF_BYTES]));
    let cases: Vec<(&str, Value, &str)> = vec![
        ("unko_no", json!(""), "unko_no"),
        ("unko_no", json!("12a"), "unko_no"),
        ("unko_no", json!("1".repeat(33)), "unko_no"),
        ("kind", json!("monthly"), "kind"),
        ("read_at", json!("2026-12-21"), "read_at"),
        ("vehicle_name", json!(long), "text_too_long"),
        ("registration_number", json!(long), "text_too_long"),
        ("pdf_base64", json!("!!!"), "pdf_base64"),
        ("pdf_base64", json!(b64(b"GIF89a")), "pdf_base64"),
        ("pdf_base64", json!(too_large), "pdf_too_large"),
    ];
    for (field, value, reason) in cases {
        let mut b = ok();
        b[field] = value;
        let (status, res) = ctx.post(t, &b).await;
        assert_eq!(
            (status, res),
            (StatusCode::BAD_REQUEST, bad(reason)),
            "{field}"
        );
    }
    assert!(ctx.store.objects().is_empty());
    assert_eq!(ctx.store.total_put_calls(), 0);

    // ちょうど 64 文字は通る
    let mut b = ok();
    b["vehicle_name"] = json!("あ".repeat(64));
    assert_eq!(ctx.post(t, &b).await.0, StatusCode::OK);

    ctx.store.fail_puts_containing("print-docs/", 1);
    let (status, res) = ctx.post(t, &ok()).await;
    let expected = json!({ "error": "internal_error" });
    assert_eq!((status, res), (StatusCode::INTERNAL_SERVER_ERROR, expected));
    assert_eq!(
        ctx.last_log(),
        (
            LogLevel::Error,
            "print-docs put failed: object store error (put)".to_owned()
        )
    );
    ctx.finish().await;
}

fn meta(read_at: &str, vehicle_name: &str) -> Vec<(&'static str, String)> {
    vec![
        ("read_at", read_at.to_owned()),
        ("vehicle_cd", "1001".to_owned()),
        ("vehicle_name", vehicle_name.to_owned()),
        ("registration_number", "品川 100 あ 12-34".to_owned()),
        ("branch_cd", "01".to_owned()),
    ]
}

fn seed(ctx: &Ctx, key: &str, meta: &[(&'static str, String)]) {
    let meta: Vec<(&str, &str)> = meta.iter().map(|(k, v)| (*k, v.as_str())).collect();
    ctx.store.seed_with_metadata(key, pdf(b"seed"), &meta);
}

/// 直近 N 分: 窓の始まりの JST の日付から今日までの prefix を LIST するだけで (object は読まない)、運行NO ごとに種類を束ね、
/// 読取日時の新しい順に返す。付随の値は運行のうち最も新しい読取のもの。形の違う key・metadata は飛ばす。
#[tokio::test(flavor = "multi_thread")]
async fn recent_groups_by_unko_no_newest_first() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let today = "2026-12-21";
    let yesterday = "2026-12-20";

    seed(
        &ctx,
        &key(t, today, "100", "daily"),
        &meta("2026-12-21T09:30:00+09:00", "旧"),
    );
    seed(
        &ctx,
        &key(t, today, "100", "etc"),
        &meta("2026-12-21T09:40:00+09:00", "新"),
    );
    seed(
        &ctx,
        &key(t, today, "200", "daily"),
        &meta("2026-12-21T09:50:00+09:00", "B"),
    );
    seed(
        &ctx,
        &key(t, yesterday, "200", "daily"),
        &meta("2026-12-20T23:50:00+09:00", "B旧"),
    );
    seed(
        &ctx,
        &key(t, today, "300", "daily"),
        &meta("2026-12-21T08:00:00+09:00", "C"),
    );
    seed(
        &ctx,
        &key(t, today, "400", "etc"),
        &meta("2026-12-21T09:45:00+09:00", "D"),
    );
    seed(
        &ctx,
        &key(t, yesterday, "400", "daily"),
        &meta("2026-12-20T23:00:00+09:00", "D旧"),
    );
    let mut no_reg = meta("2026-12-20T12:00:00+09:00", "E");
    no_reg.retain(|(k, _)| *k != "registration_number");
    seed(&ctx, &key(t, yesterday, "500", "etc"), &no_reg);
    // 範囲の外 (一昨日・別テナント)
    let old = meta("2026-12-21T09:59:00+09:00", "X");
    seed(&ctx, &key(t, "2026-12-19", "900", "daily"), &old);
    seed(&ctx, &key(Uuid::new_v4(), today, "901", "daily"), &old);
    // 形の違うもの
    let prefix = format!("print-docs/{t}/{today}/");
    seed(&ctx, &format!("{prefix}abc/daily.pdf"), &old);
    seed(&ctx, &format!("{prefix}902/other.pdf"), &old);
    seed(&ctx, &format!("{prefix}903/daily.txt"), &old);
    seed(&ctx, &format!("{prefix}904"), &old);
    seed(&ctx, &key(t, today, "905", "daily"), &[]);
    seed(
        &ctx,
        &key(t, today, "906", "daily"),
        &meta("yesterday", "X"),
    );

    let doc = |unko_no: &str, read_at: &str, name: &str, kinds: &[&str]| {
        json!({
            "unko_no": unko_no,
            "read_at": read_at,
            "vehicle_cd": "1001",
            "vehicle_name": name,
            "registration_number": "品川 100 あ 12-34",
            "branch_cd": "01",
            "kinds": kinds,
        })
    };

    let (status, res) = ctx.get_json(t, "/dtako/print-docs/recent").await;
    assert_eq!(status, StatusCode::OK);
    let expected = json!({ "docs": [
        doc("200", "2026-12-21T09:50:00+09:00", "B", &["daily"]),
        doc("400", "2026-12-21T09:45:00+09:00", "D", &["etc"]),
        doc("100", "2026-12-21T09:40:00+09:00", "新", &["daily", "etc"]),
    ]});
    assert_eq!(res, expected);
    // 既定の 60 分の窓 (09:00〜10:00 JST) は今日だけ
    assert_eq!(ctx.store.list_calls(), vec![prefix.clone()]);
    assert!(ctx.store.get_calls_containing("print-docs/").is_empty());

    let (status, res) = ctx
        .get_json(t, "/dtako/print-docs/recent?minutes=1440")
        .await;
    assert_eq!(status, StatusCode::OK);
    // 24 時間の窓 (昨日 10:00〜) は今日と昨日
    let prefixes = vec![
        prefix.clone(),
        prefix.clone(),
        format!("print-docs/{t}/{yesterday}/"),
    ];
    assert_eq!(ctx.store.list_calls(), prefixes);
    let mut e = doc("500", "2026-12-20T12:00:00+09:00", "E", &["etc"]);
    e["registration_number"] = Value::Null;
    let expected = json!({ "docs": [
        doc("200", "2026-12-21T09:50:00+09:00", "B", &["daily"]),
        doc("400", "2026-12-21T09:45:00+09:00", "D", &["daily", "etc"]),
        doc("100", "2026-12-21T09:40:00+09:00", "新", &["daily", "etc"]),
        doc("300", "2026-12-21T08:00:00+09:00", "C", &["daily"]),
        e,
    ]});
    assert_eq!(res, expected);

    let (status, res) = ctx.get_json(t, "/dtako/print-docs/recent?minutes=1").await;
    assert_eq!((status, res), (StatusCode::OK, json!({ "docs": [] })));
    assert!(ctx.logs.all().is_empty());
    ctx.finish().await;
}

/// 48 時間の窓: 今日・昨日・一昨日の 3 日分の prefix を今日から順に LIST し、2 日前の読取が出る
/// (24 時間の窓では出ない)。窓の始まりより前の読取と、窓の始まりの日より前の prefix は見ない。
#[tokio::test(flavor = "multi_thread")]
async fn recent_48_hours_reaches_two_days_ago() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let day = |d: &str| format!("print-docs/{t}/{d}/");

    seed(
        &ctx,
        &key(t, "2026-12-21", "100", "daily"),
        &meta("2026-12-21T09:00:00+09:00", "今日"),
    );
    // 2 日前 (12-19) の 12:00 = 46 時間前
    seed(
        &ctx,
        &key(t, "2026-12-19", "200", "etc"),
        &meta("2026-12-19T12:00:00+09:00", "一昨日"),
    );
    // 2 日前の 09:00 = 49 時間前 (窓の外)
    seed(
        &ctx,
        &key(t, "2026-12-19", "300", "daily"),
        &meta("2026-12-19T09:00:00+09:00", "窓の外"),
    );
    // 3 日前の prefix は LIST しない (metadata が窓の中でも出ない)
    seed(
        &ctx,
        &key(t, "2026-12-18", "400", "daily"),
        &meta("2026-12-21T09:59:00+09:00", "X"),
    );

    let doc = |unko_no: &str, read_at: &str, name: &str, kinds: &[&str]| {
        json!({
            "unko_no": unko_no,
            "read_at": read_at,
            "vehicle_cd": "1001",
            "vehicle_name": name,
            "registration_number": "品川 100 あ 12-34",
            "branch_cd": "01",
            "kinds": kinds,
        })
    };

    let (status, res) = ctx
        .get_json(t, "/dtako/print-docs/recent?minutes=1440")
        .await;
    let expected = json!({ "docs": [
        doc("100", "2026-12-21T09:00:00+09:00", "今日", &["daily"]),
    ]});
    assert_eq!((status, res), (StatusCode::OK, expected));
    let one_day = vec![day("2026-12-21"), day("2026-12-20")];
    assert_eq!(ctx.store.list_calls(), one_day);

    let (status, res) = ctx
        .get_json(t, "/dtako/print-docs/recent?minutes=2880")
        .await;
    let expected = json!({ "docs": [
        doc("100", "2026-12-21T09:00:00+09:00", "今日", &["daily"]),
        doc("200", "2026-12-19T12:00:00+09:00", "一昨日", &["etc"]),
    ]});
    assert_eq!((status, res), (StatusCode::OK, expected));
    let mut calls = one_day.clone();
    calls.extend([day("2026-12-21"), day("2026-12-20"), day("2026-12-19")]);
    assert_eq!(ctx.store.list_calls(), calls);
    assert!(ctx.store.get_calls_containing("print-docs/").is_empty());
    assert!(ctx.logs.all().is_empty());
    ctx.finish().await;
}

/// 7 日の窓 (テスト印刷用): 今日から 7 日前までの 8 日分の prefix を今日から順に LIST し、6 日前の読取が出る
/// (48 時間の窓では出ない)。窓の始まり (7 日前の同時刻) より前の読取と、8 日前の prefix は見ない。
#[tokio::test(flavor = "multi_thread")]
async fn recent_7_days_reaches_six_days_ago() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let day = |d: &str| format!("print-docs/{t}/{d}/");

    seed(
        &ctx,
        &key(t, "2026-12-21", "100", "daily"),
        &meta("2026-12-21T09:00:00+09:00", "今日"),
    );
    // 6 日前 (12-15) の 12:00 = 142 時間前
    seed(
        &ctx,
        &key(t, "2026-12-15", "200", "etc"),
        &meta("2026-12-15T12:00:00+09:00", "6 日前"),
    );
    // 7 日前 (12-14) の 09:00 = 169 時間前 (窓の外)
    seed(
        &ctx,
        &key(t, "2026-12-14", "300", "daily"),
        &meta("2026-12-14T09:00:00+09:00", "窓の外"),
    );
    // 8 日前の prefix は LIST しない (metadata が窓の中でも出ない)
    seed(
        &ctx,
        &key(t, "2026-12-13", "400", "daily"),
        &meta("2026-12-21T09:59:00+09:00", "X"),
    );

    let doc = |unko_no: &str, read_at: &str, name: &str, kinds: &[&str]| {
        json!({
            "unko_no": unko_no,
            "read_at": read_at,
            "vehicle_cd": "1001",
            "vehicle_name": name,
            "registration_number": "品川 100 あ 12-34",
            "branch_cd": "01",
            "kinds": kinds,
        })
    };

    let (status, res) = ctx
        .get_json(t, "/dtako/print-docs/recent?minutes=2880")
        .await;
    let expected = json!({ "docs": [
        doc("100", "2026-12-21T09:00:00+09:00", "今日", &["daily"]),
    ]});
    assert_eq!((status, res), (StatusCode::OK, expected));
    let two_days = vec![day("2026-12-21"), day("2026-12-20"), day("2026-12-19")];
    assert_eq!(ctx.store.list_calls(), two_days);

    let (status, res) = ctx
        .get_json(t, "/dtako/print-docs/recent?minutes=10080")
        .await;
    let expected = json!({ "docs": [
        doc("100", "2026-12-21T09:00:00+09:00", "今日", &["daily"]),
        doc("200", "2026-12-15T12:00:00+09:00", "6 日前", &["etc"]),
    ]});
    assert_eq!((status, res), (StatusCode::OK, expected));
    let mut calls = two_days.clone();
    calls.extend(
        [
            "2026-12-21",
            "2026-12-20",
            "2026-12-19",
            "2026-12-18",
            "2026-12-17",
            "2026-12-16",
            "2026-12-15",
            "2026-12-14",
        ]
        .map(day),
    );
    assert_eq!(ctx.store.list_calls(), calls);
    assert!(ctx.store.get_calls_containing("print-docs/").is_empty());
    assert!(ctx.logs.all().is_empty());
    ctx.finish().await;
}

/// 直近 N 分の検査 (1〜10080 の整数) と、保存先が並べられないときの 500。
#[tokio::test(flavor = "multi_thread")]
async fn recent_rejects_bad_minutes_and_reports_list_failure() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    for q in ["minutes=0", "minutes=10081", "minutes=abc", "minutes=-5"] {
        let path = format!("/dtako/print-docs/recent?{q}");
        let (status, res) = ctx.get_json(t, &path).await;
        assert_eq!(
            (status, res),
            (StatusCode::BAD_REQUEST, bad("minutes")),
            "{q}"
        );
    }
    assert!(ctx.store.list_calls().is_empty());

    ctx.store.fail_lists_containing("print-docs/", 1);
    let (status, res) = ctx.get_json(t, "/dtako/print-docs/recent").await;
    let expected = json!({ "error": "internal_error" });
    assert_eq!((status, res), (StatusCode::INTERNAL_SERVER_ERROR, expected));
    assert_eq!(
        ctx.last_log(),
        (
            LogLevel::Error,
            "print-docs list failed: object store error (list)".to_owned()
        )
    );
    ctx.finish().await;
}

/// 1 件: 今日から 7 日前までを新しい日から探し、最初に見つかった PDF を返す。8 日前は探さない (404)。
/// 別テナントの PDF は見えない。path の検査に落ちたら保存先を引かない。読めない = 500。
#[tokio::test(flavor = "multi_thread")]
async fn one_returns_the_newest_pdf_within_seven_days() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let other = Uuid::new_v4();
    let put = |tenant_id: Uuid, date: &str, unko_no: &str, kind: &str, tail: &[u8]| {
        let k = key(tenant_id, date, unko_no, kind);
        ctx.store.seed(&k, pdf(tail), "application/pdf");
    };
    put(t, "2026-12-14", "100", "daily", b"seven days ago");
    put(t, "2026-12-13", "200", "daily", b"eight days ago");
    put(t, "2026-12-21", "300", "etc", b"today");
    put(t, "2026-12-18", "300", "etc", b"older");
    put(other, "2026-12-21", "400", "daily", b"other tenant");

    for (path, tail) in [
        ("/dtako/print-docs/100/daily", b"seven days ago".as_slice()),
        ("/dtako/print-docs/300/etc", b"today".as_slice()),
    ] {
        let (status, bytes, content_type) = ctx.get(t, path).await;
        let expected = (StatusCode::OK, pdf(tail), "application/pdf".to_owned());
        assert_eq!((status, bytes, content_type), expected, "{path}");
    }
    let reads = ctx.store.get_calls_containing("/100/daily.pdf");
    assert_eq!(reads.len(), 8);

    for path in [
        "/dtako/print-docs/200/daily",
        "/dtako/print-docs/400/daily",
        "/dtako/print-docs/100/etc",
    ] {
        let (status, res) = ctx.get_json(t, path).await;
        assert_eq!(
            (status, res),
            (StatusCode::NOT_FOUND, json!({ "error": "not_found" }))
        );
    }
    assert!(ctx.store.get_calls_containing("2026-12-13").is_empty());

    let reads_before = ctx.store.get_calls_containing("print-docs/");
    for path in [
        "/dtako/print-docs/12a/daily",
        "/dtako/print-docs/100/monthly",
    ] {
        let (status, res) = ctx.get_json(t, path).await;
        assert_eq!(
            (status, res),
            (StatusCode::BAD_REQUEST, bad("path")),
            "{path}"
        );
    }
    assert_eq!(ctx.store.get_calls_containing("print-docs/"), reads_before);

    ctx.store.fail_gets_containing("/300/etc.pdf", 1);
    let (status, res) = ctx.get_json(t, "/dtako/print-docs/300/etc").await;
    let expected = json!({ "error": "internal_error" });
    assert_eq!((status, res), (StatusCode::INTERNAL_SERVER_ERROR, expected));
    assert_eq!(
        ctx.last_log(),
        (
            LogLevel::Error,
            "print-docs read failed: object store error (get)".to_owned()
        )
    );
    ctx.finish().await;
}

// --- 終端の欠けた FlateDecode stream の修復 (`pdf_flate`。Refs ippoan/alc-app#1191) ---
// PDF はここで合成する (古典的な xref 表の小さな PDF)。中身は作り物。

/// 終わりまで圧縮した zlib データ (正常)。
fn zlib_full(raw: &[u8]) -> Vec<u8> {
    let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
    e.write_all(raw).unwrap();
    e.finish().unwrap()
}

/// `flush` までで `finish` しない zlib データ (終端ブロックと adler32 が無い)。
fn zlib_truncated(raw: &[u8]) -> Vec<u8> {
    let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
    e.write_all(raw).unwrap();
    e.flush().unwrap();
    e.get_ref().clone()
}

/// stream の object の中身 (`obj` と `endobj` の間)。
fn stream_obj(dict: &str, eol: &str, data: &[u8]) -> Vec<u8> {
    let head = format!("<< {dict} >>\nstream{eol}");
    [head.as_bytes(), data, b"\nendstream"].concat()
}

/// 古典的な xref 表の PDF。`objects` は (番号, `obj` と `endobj` の間)。載っていない番号は free。trailer の辞書に `extra` を足す。
fn classic_pdf(objects: &[(usize, Vec<u8>)], size: usize, extra: &str) -> Vec<u8> {
    let mut out = b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n".to_vec();
    let mut offsets = vec![None; size];
    for (num, body) in objects {
        offsets[*num] = Some(out.len());
        out.extend_from_slice(format!("{num} 0 obj\n").as_bytes());
        out.extend_from_slice(body);
        out.extend_from_slice(b"\nendobj\n");
    }
    let xref = out.len();
    out.extend_from_slice(format!("xref\n0 {size}\n").as_bytes());
    for at in offsets {
        let line = match at {
            Some(at) => format!("{at:010} 00000 n \n"),
            None => "0000000000 65535 f \n".to_owned(),
        };
        out.extend_from_slice(line.as_bytes());
    }
    let trailer =
        format!("trailer\n<< /Size {size} /Root 1 0 R{extra} >>\nstartxref\n{xref}\n%%EOF\n");
    out.extend_from_slice(trailer.as_bytes());
    out
}

fn catalog() -> Vec<(usize, Vec<u8>)> {
    vec![
        (1, b"<< /Type /Catalog /Pages 2 0 R >>".to_vec()),
        (2, b"<< /Type /Pages /Kids [] /Count 0 >>".to_vec()),
    ]
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// `at` から始まる stream の object の (`/Length` の値, データ)。データの後ろが `endstream` であることも確かめる。
fn stream_at(pdf: &[u8], at: usize) -> (usize, Vec<u8>) {
    let obj = &pdf[at..];
    let l = find(obj, b"/Length ").unwrap() + 8;
    let digits = obj[l..].iter().take_while(|b| b.is_ascii_digit()).count();
    let n: usize = std::str::from_utf8(&obj[l..l + digits])
        .unwrap()
        .parse()
        .unwrap();
    let s = find(obj, b"stream").unwrap() + 6;
    let s = s + if obj[s..].starts_with(b"\r\n") { 2 } else { 1 };
    assert!(obj[s + n..].starts_with(b"\nendstream"));
    (n, obj[s..s + n].to_vec())
}

/// xref 表の各行 (`startxref` の指す先から)。`startxref` が `xref` を指すことも確かめる。
fn xref_rows(pdf: &[u8]) -> Vec<(usize, u16, bool)> {
    let tail = std::str::from_utf8(&pdf[pdf.len() - 40..]).unwrap_or_default();
    let tail = tail.rsplit("startxref\n").next().unwrap();
    let at: usize = tail.lines().next().unwrap().parse().unwrap();
    let text = String::from_utf8_lossy(&pdf[at..]).into_owned();
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("xref"));
    let size: usize = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    lines
        .take(size)
        .map(|l| {
            let parts: Vec<&str> = l.split_whitespace().collect();
            (
                parts[0].parse().unwrap(),
                parts[1].parse().unwrap(),
                parts[2] == "n",
            )
        })
        .collect()
}

/// 終端の欠けた stream を持つ PDF の作り物: CRLF の後・`/Length1` 付きのフォント (4) と LF の後の中身 (7) が終端欠け、
/// 正常な FlateDecode (3) と FlateDecode でない stream (6)。番号 0・5 は欠け。
struct Truncated {
    input: Vec<u8>,
    font: Vec<u8>,
    content: Vec<u8>,
    intact: Vec<u8>,
}

fn truncated_fixture() -> Truncated {
    let font: Vec<u8> = (0..4000u32).map(|i| (i * 7 % 251) as u8).collect();
    let content = b"BT /F1 12 Tf 72 712 Td (dummy) Tj ET\n".repeat(20);
    let intact = zlib_full(b"q 1 0 0 1 0 0 cm Q");
    let font_z = zlib_truncated(&font);
    let content_z = zlib_truncated(&content);
    let mut objects = catalog();
    let font_dict = format!(
        "/Length1 {} /Length {} /Filter /FlateDecode",
        font.len(),
        font_z.len()
    );
    let intact_dict = format!("/Filter /FlateDecode /Length {}", intact.len());
    let content_dict = format!("/Length {} /Filter [/FlateDecode]", content_z.len());
    objects.push((3, stream_obj(&intact_dict, "\n", &intact)));
    objects.push((4, stream_obj(&font_dict, "\r\n", &font_z)));
    objects.push((6, stream_obj("/Length 5", "\n", b"BT ET")));
    objects.push((7, stream_obj(&content_dict, "\n", &content_z)));
    let input = classic_pdf(&objects, 8, " /Info 2 0 R");
    Truncated {
        input,
        font,
        content,
        intact,
    }
}

/// 直った PDF: 終端欠けの stream は StreamEnd まで伸長でき中身が元と同じ・`/Length` が実バイト数と一致、xref の各行の位置に
/// `N 0 obj` があり番号の欠けは free、`startxref` が `xref` を指す。正常な stream・FlateDecode でない stream・直した最初の
/// `/Length` より前はバイト列のまま。trailer の辞書は元のまま。
fn assert_repaired(stored: &[u8], f: &Truncated) {
    assert_ne!(stored, f.input);
    let rows = xref_rows(stored);
    assert_eq!(rows.len(), 8);
    for (num, (at, gen, used)) in rows.iter().enumerate() {
        if [0, 5].contains(&num) {
            assert_eq!((*at, *gen, *used), (0, 65535, false), "{num}");
        } else {
            assert!(used, "{num}");
            assert!(
                stored[*at..].starts_with(format!("{num} 0 obj").as_bytes()),
                "{num}"
            );
        }
    }
    for (num, raw) in [(4, f.font.as_slice()), (7, f.content.as_slice())] {
        let (n, data) = stream_at(stored, rows[num].0);
        assert_eq!(n, data.len());
        let mut z = Decompress::new(true);
        let mut out = Vec::with_capacity(raw.len() + 1);
        let status = z
            .decompress_vec(&data, &mut out, FlushDecompress::Finish)
            .unwrap();
        assert_eq!((status, out.as_slice()), (Status::StreamEnd, raw), "{num}");
        assert_eq!(z.total_in(), n as u64, "{num}");
    }
    let intact = (f.intact.len(), f.intact.clone());
    assert_eq!(stream_at(stored, rows[3].0), intact);
    assert_eq!(stream_at(stored, rows[6].0), (5, b"BT ET".to_vec()));
    let font_length = rows[4].0 + find(&stored[rows[4].0..], b"/Length ").unwrap() + 8;
    assert_eq!(stored[..font_length], f.input[..font_length]);
    let trailer = b"trailer\n<< /Size 8 /Root 1 0 R /Info 2 0 R >>\nstartxref\n";
    assert!(find(stored, trailer).is_some());
    assert!(stored.ends_with(b"%%EOF\n"));
}

/// 置く: 終端の欠けた stream を圧縮し直し、`/Length` と xref を作り直してから保存先に置く。
#[tokio::test(flavor = "multi_thread")]
async fn post_repairs_truncated_flate_streams() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let f = truncated_fixture();
    let (status, _) = ctx.post(t, &body("1234567", "daily", NOW, &f.input)).await;
    assert_eq!(status, StatusCode::OK);
    let (stored, _) = ctx
        .store
        .object(&key(t, "2026-12-21", "1234567", "daily"))
        .unwrap();
    assert_repaired(&stored, &f);
    assert!(ctx.logs.all().is_empty());
    ctx.finish().await;
}

/// 1 件: 取り込み口で直す前に置いた終端欠けの PDF も、読み出しの口で直して返す (保存先の中身は変えない)。
/// 正常な PDF はバイト列のまま返す。
#[tokio::test(flavor = "multi_thread")]
async fn one_returns_repaired_pdf_for_stored_truncated_pdf() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let f = truncated_fixture();
    let k = key(t, "2026-12-20", "500", "etc");
    ctx.store.seed(&k, f.input.clone(), "application/pdf");
    let (status, bytes, content_type) = ctx.get(t, "/dtako/print-docs/500/etc").await;
    assert_eq!(
        (status, content_type.as_str()),
        (StatusCode::OK, "application/pdf")
    );
    assert_repaired(&bytes, &f);
    assert_eq!(ctx.store.object(&k).unwrap().0, f.input);

    let raw = b"BT ET\n".repeat(50);
    let full = zlib_full(&raw);
    let mut objects = catalog();
    let dict = format!("/Length {} /Filter /FlateDecode", full.len());
    objects.push((3, stream_obj(&dict, "\n", &full)));
    let intact = classic_pdf(&objects, 4, "");
    let k = key(t, "2026-12-21", "600", "daily");
    ctx.store.seed(&k, intact.clone(), "application/pdf");
    let (status, bytes, _) = ctx.get(t, "/dtako/print-docs/600/daily").await;
    assert_eq!((status, bytes), (StatusCode::OK, intact));
    ctx.finish().await;
}

/// startxref の値を `at` に差し替える (xref stream を指す PDF の作り物)。
fn point_startxref(mut pdf: Vec<u8>, at: usize) -> Vec<u8> {
    let sx = pdf.windows(10).rposition(|w| w == b"startxref\n").unwrap();
    pdf.truncate(sx);
    pdf.extend_from_slice(format!("startxref\n{at}\n%%EOF\n").as_bytes());
    pdf
}

/// 直さない: 正常な PDF と、直せない PDF (伸長がエラー・`/Length` が間接参照か無い・`endstream` が無い・`stream` の後に改行が無い・
/// `/Length` が PDF の外まで・xref stream・`/Prev` がある・`/Size` を超える番号・`obj` の前が `N G` でない) は入力のバイト列のまま置く。
#[tokio::test(flavor = "multi_thread")]
async fn post_keeps_pdfs_it_should_not_repair_byte_for_byte() {
    let ctx = Ctx::start().await;
    let t = Uuid::new_v4();
    let raw = b"BT ET\n".repeat(50);
    let cut = zlib_truncated(&raw);
    let with = |dict: &str, eol: &str, data: &[u8], size: usize, extra: &str| {
        let mut objects = catalog();
        objects.push((3, stream_obj(dict, eol, data)));
        classic_pdf(&objects, size, extra)
    };
    let cut_dict = format!("/Length {} /Filter /FlateDecode", cut.len());
    let truncated = with(&cut_dict, "\n", &cut, 4, "");
    let full = zlib_full(&raw);
    let corrupt = [&[0x78, 0x9c][..], &[0xff; 16]].concat();
    let no_endstream = {
        let mut objects = catalog();
        let head = format!("<< {cut_dict} >>\nstream\n");
        objects.push((3, [head.as_bytes(), &cut, b"\nend"].concat()));
        classic_pdf(&objects, 4, "")
    };
    // trailer の /Size だけを 3 にする (object 3 が /Size を超える。組み立ては /Size 4 で行う)
    let mut size_too_small = truncated.clone();
    let at = find(&size_too_small, b"/Size 4").unwrap() + 6;
    size_too_small[at] = b'3';
    let first_obj = find(&truncated, b"1 0 obj").unwrap();
    let mut commented = truncated.clone();
    commented.splice(9..9, b"%objects\n".iter().copied());
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "intact",
            with(
                &format!("/Length {} /Filter /FlateDecode", full.len()),
                "\r\n",
                &full,
                4,
                "",
            ),
        ),
        ("no streams", classic_pdf(&catalog(), 3, "")),
        (
            "corrupt",
            with(
                &format!("/Length {} /Filter /FlateDecode", corrupt.len()),
                "\n",
                &corrupt,
                4,
                "",
            ),
        ),
        (
            "indirect length",
            with("/Length 9 0 R /Filter /FlateDecode", "\n", &cut, 4, ""),
        ),
        ("no length", with("/Filter /FlateDecode", "\n", &cut, 4, "")),
        ("no endstream", no_endstream),
        ("no eol", with(&cut_dict, " ", &cut, 4, "")),
        (
            "length past the end",
            with("/Length 99999 /Filter /FlateDecode", "\n", &cut, 4, ""),
        ),
        ("xref stream", point_startxref(truncated.clone(), first_obj)),
        ("prev", with(&cut_dict, "\n", &cut, 4, " /Prev 9")),
        ("size too small", size_too_small),
        ("bad header", commented),
    ];
    for (i, (name, input)) in cases.into_iter().enumerate() {
        let unko_no = format!("{}", 100 + i);
        let (status, _) = ctx.post(t, &body(&unko_no, "daily", NOW, &input)).await;
        assert_eq!(status, StatusCode::OK, "{name}");
        let (stored, _) = ctx
            .store
            .object(&key(t, "2026-12-21", &unko_no, "daily"))
            .unwrap();
        assert!(stored == input, "{name}");
    }
    // 対照: 同じ作りで直せる形なら直る
    let (status, _) = ctx.post(t, &body("999", "daily", NOW, &truncated)).await;
    assert_eq!(status, StatusCode::OK);
    let (stored, _) = ctx
        .store
        .object(&key(t, "2026-12-21", "999", "daily"))
        .unwrap();
    assert_ne!(stored, truncated);
    ctx.finish().await;
}

/// 伸長後の大きさの上限: 1 stream の上限・全体の合計の上限のどちらかを超えたら直さない (ちょうどなら直す)。
#[test]
fn repair_respects_inflated_size_limits() {
    let raw = vec![b'x'; 100];
    let cut = zlib_truncated(&raw);
    let dict = format!("/Length {} /Filter /FlateDecode", cut.len());
    let mut objects = catalog();
    objects.push((3, stream_obj(&dict, "\n", &cut)));
    objects.push((4, stream_obj(&dict, "\n", &cut)));
    let input = classic_pdf(&objects, 5, "");
    let repaired = |per_stream: usize, total: usize| {
        repair_with_limits(input.clone(), per_stream, total) != input
    };
    assert!(!repaired(99, 1000));
    assert!(repaired(100, 1000));
    assert!(!repaired(100, 199));
    assert!(repaired(100, 200));
    assert_eq!(
        repair_truncated_flate(input.clone()),
        repair_with_limits(input, 100, 200)
    );
}
