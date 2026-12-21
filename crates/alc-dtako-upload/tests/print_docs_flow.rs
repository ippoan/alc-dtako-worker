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

use std::sync::Arc;

use alc_core_wasm::TenantId;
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
