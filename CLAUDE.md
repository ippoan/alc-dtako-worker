# alc-dtako-worker

デジタコの運行 CSV のアップロード・分割の Cloudflare Worker `alc-dtako` と、その route の crate `alc-dtako-upload`。
rust-alc-api を Cloudflare Workers へ分ける 2 本目 (Refs ippoan/rust-alc-api#725)。型は 1 本目の ippoan/alc-vein-worker と同じ。
口は 54 本: `POST /upload` (zip の取り込み。日別は書かず、要再計算の印だけ付ける)・`POST /internal/rerun/{upload_id}` (やり直し)・`POST /split-csv/{upload_id}` (分割 1 件)・`POST /split-csv-all` (一括分割)・`POST /recalculate` (月の全員)・`POST /recalculate-driver` (乗務員 1 人)・`POST /recalculate-drivers` (乗務員の一括) の再計算 (この 4 つは応答が event-stream)・`POST /recalculate-pending` (印の付いた 乗務員 × 月 の再計算。応答は JSON)・履歴の読み取り `GET /uploads`・`GET /internal/pending`・`GET /internal/download/{upload_id}`・機械の取り込み `POST /dtako-logs/bulk` (車両の現在地のログの一括 upsert)・`POST /dvr/notifications` (DVR の動画通知の起票)・`POST /dvr/files/{id}` (動画の実体を R2 に置く) (W5a。この 3 つは rust-alc-api と同じ形で、失敗は status だけ)・`GET /dvr/file?serial_no=&file_name=` (R2 に置いた動画の読み返し。relay の DVR 動画ビューアが theearth より先に見る。失敗は status だけ)・勤怠向けの読み取り `GET /dtako/events`・`GET /dtako/events/etags` (W5b。`etags` の ETag は勤怠の月の指紋の入力なので形を変えない)・画面向けの読み取りと分類の更新 22 口 (`GET /drivers`・`/vehicles`・`/work-times`・`/daily-hours`・`/daily-hours/{driver_id}/{date}/segments`・`/operations`・`/internal/operations`・`/operations/calendar`・`/operations/{unko_no}` (GET と DELETE)・`/operations/{unko_no}/csv/{csv_type}` (内部用の別名 `/internal/operations/{unko_no}/csv/{csv_type}` も)・`/dtako/operation-changes`・`/event-classifications` と `PUT /event-classifications/{id}`・`/scraper/history` (GET と POST)・`/dtako-logs/{current,current/select,by-date,by-date-range,added}`。W5c-1。`crates/alc-dtako-upload/src/screen.rs`)・Y時間 export `GET /dtako/y-time-export`・`POST /dtako/y-time-rows` (W5c-2。`crates/alc-dtako-upload/src/ytime/`)・拘束時間の帳票 `GET /restraint-report`・`POST /restraint-report/compare-csv` (W5c-3) と その PDF `GET /restraint-report/pdf`・`GET /restraint-report/pdf-stream` (W5c-4。PDF の描画は `crates/alc-pdf/`、日本語フォント同梱。`crates/alc-dtako-upload/src/restraint/`)。車両のエラーの起票 5 口 (W5c-5。`POST /dtako/tickets` (起票)・`PATCH /dtako/tickets/{id}/scraped` (結果の反映) は email-receiver が内部用の proxy から、`GET /dtako/tickets`・`GET /dtako/tickets/{id}`・`POST /dtako/tickets/close` (close_token で閉じる。token からテナントを逆引きする SECURITY DEFINER の関数) は画面から。`crates/alc-dtako-upload/src/tickets.rs`)。車両の現在地のログの退避 (W9。定時実行 `scheduled` は本番だけ、書き戻しは内部の口 `POST /internal/archive/restore` で auth-worker の MCP ツールから。`crates/alc-dtako-upload/src/logs_archive.rs`)。日報・ETC利用明細書の PDF の置き場 3 口 (`POST /dtako/print-docs` は relay が auth-worker の RPC から、`GET /dtako/print-docs/recent?minutes=`・`GET /dtako/print-docs/{unko_no}/{kind}` は画面から。DB は使わず R2 の `print-docs/` に置き、付随の値は customMetadata。`crates/alc-dtako-upload/src/print_docs.rs`。Refs ippoan/alc-app#1191)。構造は `.claude/skills/alc-dtako-worker-map`、詳細は `README.md`。
直下 = Worker 本体 (workspace の root)。`crates/alc-dtako-upload/` = route の crate (口 `routes`・画面向けの読み取り `screen`・Y時間 export `ytime`・車両のエラーの起票 `tickets`・取り込みの流れ `ingest`・再計算の流れ `recalc`・分割の流れ `split`・zip の展開 `archive`・段の所要 `timing`・SQL の定数 `repo::sql`・それを流す `pg`・保存先の層 `store`。接続も R2 の実装も持たない)。`crates/alc-compare/`・`crates/alc-csv-parser/` = backend と共有の計算 crate (正本はこの repo。下の「rev を上げる手順」)。

## コマンド

```bash
bash scripts/check-exposure.sh && bash scripts/check-exposure-test.sh   # 公開範囲の検査と陰性対照
cargo fmt --check && cargo clippy --locked --target wasm32-unknown-unknown --release -- -D warnings
# テスト (DB = 組み込みの PostgreSQL、保存先 = 偽物) + coverage 100% の gate
bash scripts/fetch-migrations.sh && cargo llvm-cov clean --workspace && cargo llvm-cov --locked -p alc-dtako-upload -p alc-pdf --text > cov-alc-dtako-upload.txt && for p in alc-compare alc-csv-parser; do cargo llvm-cov clean --workspace && cargo llvm-cov --locked -p $p --text > cov-$p.txt; done && bash scripts/check_coverage_100.sh $(printf -- '--use-cache cov-%s.txt ' alc-dtako-upload alc-compare alc-csv-parser)
worker-build --release                                                  # worker-build 0.8.7
npx wrangler@4.144.0 deploy --dry-run [--env staging]                   # 配信しない
```

## 規範

- **公開範囲と、その検査を弱めない。** この Worker は JWT を検証せず `X-Tenant-ID` を信頼する。本番の到達経路は auth-worker からの Service Binding だけ
  (`workers_dev` / `preview_urls` = false、route 無し)。`scripts/check-exposure.sh` と陰性対照 `check-exposure-test.sh` を緩めない・外さない。
- **`wrangler.toml` の表の順を変えない・前の方に表を足さない。** 陰性対照は `[build]` の初出の前・
  `[env.staging]` 直後の `[env.staging.observability]` という位置に行を挿す作りで、順が変わると検査が意味を失う
  (その 2 つの文字列を、その表より前のコメントにも書かない)。新しい表は `[placement]` より後に置く。worker 名・binding・`[version_metadata]` (2 か所) も変えない。
- **Hyperdrive の binding `DTAKO_HYPERDRIVE` はトップレベル (本番) にだけ置く。** 設定は実行用ロールのもの 1 つを複数の worker で
  共有する (worker ごとに作らない)。`env.*` の下に `hyperdrive` を置かない (本番の DB へ届くため)。
  平文の DB binding (`vpc_services` 等) を本番に置かない。Durable Object と Container は持たない。どれも `check-exposure.sh` が検査する。
- **staging の R2 は staging 用の bucket** (`env.*` から本番の bucket を指さない)。**secret・binding・入口 (route) を増やさない** (token は org の secret)。
- **public repo。** ホスト名・IP・account ID・Tunnel ID・project ref・テナント ID・メール・接続文字列・workers.dev の subdomain の実物を、
  コード・コメント・commit・PR に書かない (`wrangler.toml` に既に在る binding 用の ID は別。ほかの場所へ写さない)。
- **タグ `v*` = 本番。** main へのマージは staging に出るだけ。本番は Actions の Tag Release を手動で打つ。手で `v*` のタグを push しない。
- DB 操作は共通 crate `alc-worker-db` (ippoan/alc-worker-kit) の `PgClient::tenant_tx` だけを通す (戻り値は `TxOutput`)。
  SQL は `crates/alc-dtako-upload` の `repo::sql` の 1 か所、流すのは `pg.rs` の 1 か所。**名前付き prepared statement を呼ぶコード
  (`execute`・`query`・`query_one`・`query_opt`・`prepare`) を足さない** — 使うのは `TenantTx` の `query_typed` 系と `execute_typed` だけ
  (Hyperdrive 経由では名前付きの文で接続が切れる)。生の `tokio_postgres::Client` を `src/db.rs` の外へ出さない。
- **分割の出力 (R2 の key と中身のバイト列) を backend と変えない** — 分ける本体は `alc_csv_parser::split_csv_entry` を呼ぶ (写さない・整えない)。
  ログ (`split::LogSink`)・応答の本文・履歴の `error_message` に key・運行NO・upload_id・テナント ID・入力の値・エラーの生の文を出さない (固定の語だけ。一覧 2 口の**成功の本文**だけは、ヘッダーのテナント自身の履歴の列をそのまま返す)。`unsafe` を書かない (`Send` は `worker::send` の型で)。
- **DB の検査と coverage の gate を弱めない。** `tests/sql_db.rs` は migration が未取得なら失敗する作り (skip・`#[ignore]` にしない)。
  CI は本数を target ごとに固定して回す (`ci.yml` の `sql_db` 20・`store` 10・`split_flow` 20・`upload_flow` 22・`machine_flow` 9・`events_flow` 6・`screen_flow` 9・`ytime_flow` 3・`restraint_flow` 8・`tickets_flow` 4・`archive_flow` 9・`print_docs_flow` 5・共通の crate は別の回で `alc-compare` 133・`alc-csv-parser` 67・`alc-pdf` 10。足したら数も上げる)。`coverage_100.toml` の登録を外さない。
  route の crate の通常の依存に `tokio` を入れない (待ちは `store::Sleeper` 越し。R2 の読み書きは `store::ObjectStore` 越し)。
- **`pglite-oxide` は `=0.5.0` に固定**、wasmer 系 13 crate は `Cargo.lock` で alpha 版に pin (Rust 1.92.0 で通る版。toolchain は上げない)。
  lock を作り直したら pin し直す (README の「lock の pin」)。本番の wasm に pglite / wasmer を入れない。

## rev を上げる手順
- **`alc-csv-parser`・`alc-compare` の正本はこの repo の `crates/`** (path 依存。ippoan/rust-alc-api 79029aa から写した。Refs ippoan/rust-alc-api#736)。rust-alc-api が後の段でここから引くまでは、直すときは**両方の repo に入れる**。
- **`alc-core-wasm`** と **`alc-worker-db`** (どちらも ippoan/alc-worker-kit。**2 つは同じ rev で一緒に上げる**): 直下の `Cargo.toml` の
  `[workspace.dependencies]` の `rev` を変え (**書くのはここだけ**)、`cargo update -p alc-core-wasm -p alc-worker-db` で `Cargo.lock` も更新する。その後
  `cargo tree -i <名前> --target wasm32-unknown-unknown` で出どころが 1 つだけ (`worker`・`tokio-postgres` も版が 1 つ) を確かめ、テストを通す (分割の出力の固定の期待値 `split_output_matches_hand_written_bytes` が上げる前後とも通ること)。
- **alc-migrations** (テストが流す SQL): `scripts/ALC_MIGRATIONS_REV` の 1 行 (**rev を書くのはここだけ**。ippoan/rust-alc-api が固定している rev と揃える)。
