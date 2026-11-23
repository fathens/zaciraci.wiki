# NearBlock 同期

NearBlocks API から Ref Finance (`v2.ref-finance.near`) のスワップフローを収集し、mpg (zaciraci-mpg) に保存する仕組みの運用情報をまとめる。

実装は `crates/ref_flow` (Rust、backend プロセス内の cron タスク)。前身はローカル Mac の cron で動く Python コレクタ `.tmp/ref_flow/collect.py`。

## 現在の状態

| 項目 | 状態 | 更新日 |
|---|---|---|
| Rust コレクタ | 1.5.1 で安定稼働 (fly v30)。1.5.1 以降は 429・サイクル欠落・滞留なし | 2026-11-23 |
| 本番 (fly.io) | 1.5.1 (fly release v30、タグ `1.5.1`、11-05 11:48 UTC デプロイ)。`REF_FLOW_ENABLED=true` | 2026-11-05 |

## 構成

```
NearBlocks v3 API
   │  list   /v3/accounts/v2.ref-finance.near/receipts?limit=100
   │  enrich /v3/txns/{hash}/receipts
   ▼
crates/ref_flow (backend 内 tokio タスク、cron "0 0,30 * * * *")
   forward → recent gaps → enrich → old gaps → cleanup
   ▼
mpg: ref_flow_receipts / ref_flow_txs / ref_flow_trades
     ref_flow_collector_state / ref_flow_ledger / ref_flow_runs
```

### 1 サイクルの流れ

1. **forward**: 最新から `since_ns` まで list ページを遡る (最大 100 ページ)。収まらなければ gap として登録し次サイクルへ。
2. **recent gaps**: 直近の gap をサイクル開始から 10 分以内で消化。
3. **enrich**: 未 enrich の tx (`enriched_at IS NULL`) を 30 分バケット新しい順のラウンドロビンで取り出し、レシートツリーを取得して約定を復元。4 ワーカー。
4. **old gaps**: 残り時間で古い gap を消化。
5. **cleanup**: `REF_FLOW_RETENTION_DAYS` (既定 90、下限 31) より古い行をバッチ削除。

サイクル間隔の下限は 10 分。1 サイクルの上限は 25 分。

### 約定の復元ルール

- 正は Ref コントラクトのログ `Swapped {in} {tok} for {out} {tok}` と `Swap_by_output ...`。JSON の数値や `outcome.result` は使わない (serde の f64 丸め、u64 超の値が 43%)。
- `ft_on_transfer` の `msg` は JSON 文字列リテラルとして 1 段ずつ unescape (最大 4 段)。空 msg は deposit。
- 経路形状は Chain / Split。Split の総量は先頭 token_in / 末尾 token_out を共有する leg の和。ホップごとの数量も保存。
- 3 回失敗した tx は隔離 (`attempts`)。パーサ修正後の再 enrich は `persistence::ref_flow::tx::reset_enrichment`。

## テーブル

| テーブル | 役割 | 主キー |
|---|---|---|
| `ref_flow_receipts` | list で得た swap / ft_on_transfer レシート (成功・失敗とも) | `receipt_id` |
| `ref_flow_txs` | 成功 tx の enrich マーカー (`enriched_at`, `attempts`, `trade_count`) | `tx_hash` |
| `ref_flow_trades` | 復元した約定 (経路、ホップ別数量、手数料) | `receipt_id` |
| `ref_flow_collector_state` | コレクタ状態 (JSONB、CAS version、1 行のみ) | `id = 1` |
| `ref_flow_ledger` | UTC 日ごとのリクエスト数 | `day` |
| `ref_flow_runs` | パスごとの実行記録 (stream, credits, http429, note, parse_stats) | `id` |

マイグレーション: `2026-10-26-000000_create_ref_flow_tables`, `2026-10-26-000001_create_ref_flow_collector_state`。

データの注意点:

- 収録は 2026-09-10 から。それ以前 (08-29〜09-09) の旧形式の行は投入していない。11-05 12:27 UTC までの分は Python 版の raw アーカイブからの移行データ。
- 2026-10-06 より前の約定は `fee_bps` が NULL。`pool_info` のスナップショットがその日以降しか無いため。

## 設定

| キー | 置き場所 | 既定 | 意味 |
|---|---|---|---|
| `NEARBLOCKS_API_KEY` | fly secret | 未設定 | Bearer キー。未設定ならコレクタは待機 |
| `REF_FLOW_ENABLED` | config_store | `false` | kill switch。毎 tick 再読込 |
| `REF_FLOW_CRON_SCHEDULE` | config_store | `0 0,30 * * * *` | サイクル時刻 |
| `REF_FLOW_RETENTION_DAYS` | config_store | `90` | 保持日数 (下限 31) |
| `REF_FLOW_DAY_ALLOW_CAP` | config_store | `113000` | 日次予算の上限。組込上限を下げる方向にのみ効く |

Standard プランの定数 (`budget::STANDARD`) はコンパイル時定数。

## NearBlocks API と予算

### 2026-11-05 実測: バースト上限は約 5 req/s

本番初日 (11-04 15:00〜23:30 UTC) に enrich の約半数が `stop=RateLimited` で終わり、サイクルごとに 55 分の cooldown に入った (16 サイクル中 8 回)。`probe_rate_mt.py` で計測した結果、10 秒あたり 40 リクエストは常に通り、56 リクエストで 429 が返る。つまり上限は約 5 req/s で、Rust 版は設定値 5 req/s をそのまま達成していたため余裕がなかった (Python 版は同じ 5 req/s 設定でもレイテンシ律速で実効 3.3 req/s)。対処は `feature/ref-flow-rate-margin`: 4 req/s に下げる、429 時は全ワーカーを `Retry-After` (下限 10 秒、上限 120 秒) だけ止める、各 pass の 429 件数を `ref_flow_runs.http429` に記録する。

| 項目 | 値 |
|---|---|
| プラン | Standard (2026-09-19 移行) |
| プロバイダ上限 | 187,500 req/日、3,750,000 req/月、500 req/分 |
| 自主上限 | 113,000 req/日 (3.6M/31)、月 3,600,000、サイクル 6,000 |
| レート | 420 req/分、最小間隔 250 ms (4 req/s; 1.5.0 では 200 ms で 429 多発) |
| User-Agent | `zaciraci-flow-sampler` (独自 UA でないと Cloudflare が 403) |
| 単位 | list 1 ページ = 1 リクエスト、enrich 1 tx = 1 リクエスト |

予算は Python `budget.py` と同じ方針: forward 用の前倒し予備 R(t)、暦月・31 日ローリング・enrich 壁の 3 つの壁、日内ペーシング。各 HTTP 試行前に台帳へ前払い計上 (fail-closed)。429 を受けたら 55 分 cooldown。

実測 (2026-10 下旬): forward 約 0.9k/日、新規 tx の enrich に必要なのは約 25k/日。Python が 110.5k/日張り付きなのは 09-07 以降の履歴バックログ (約 383 万 tx) を消化しているため。

実測 (2026-11-06〜11-22): backlog 消化後の消費は 15k〜54k/日 (日次上限 113k の半分以下)、31 日合計は月間壁の 18%。

同じ API キーで別のコレクタ (退役した Python 版など) を並走させない。台帳が独立なので月間壁を越え、同じ :00/:30 に enrich が重なると 500 req/分を超えて毎サイクル 429 → 55 分 cooldown になる。

## 監視

- **鮮度**: `ref_flow_runs` の最新 `fwd` 行の `run_at`。`note` の `stop=` 理由。
- **予算**: `ref_flow_ledger` の当日 `requests` と 31 日合計。`ref_flow_runs.http429`。
- **網羅率**: `persistence::ref_flow::tx::coverage_by_bucket` (30 分バケットの enriched / ok)。
- **状態**: `ref_flow_collector_state.state` の `gaps` 件数 (上限 64)、`cooldown_until`。

```sql
-- 最新のパス
SELECT run_at, stream, pages, receipts, trades, credits, http429, note
  FROM ref_flow_runs ORDER BY run_at DESC LIMIT 10;

-- 直近 31 日の消費
SELECT sum(requests) FROM ref_flow_ledger WHERE day > current_date - 31;

-- pending の滞留
SELECT count(*) FROM ref_flow_txs WHERE enriched_at IS NULL;
```

### 接続方法

読み取り専用ロール `watcher` で接続する。SQL は標準入力から流せる。

```
printf '%s\n' "SELECT ..." | fly mpg connect k1v53ol527k08q6p -u watcher -d fly-db
```

クラスタ ID は 11-05 時点の `z7y24ody2gmogqd1` から変わっている。接続できないときは `fly mpg list -o f-athens` で確認する。

### 特記事項 (2026-11-23)

- forward が 100 ページ上限に達することがある (11-10〜11-21 に 7 回)。いずれも同じサイクル内の gap パスで閉じており、取りこぼしはない。
- 11-12 と 11-15 は enrich パスが 1 回少ない (fwd 48 に対し 47)。原因は未調査。データへの影響はない。
- `.tmp/ref_flow/Makefile.toml` の `verify` タスクは旧クラスタ ID を指したまま (要修正)。

## 決定の記録

| 日付 | 決定 |
|---|---|
| 2026-10-25 | 生 JSON は DB に入れない。正規化 3 テーブル + 状態 3 テーブル |
| 2026-10-25 | sampling 廃止、全件 enrich。超過時は間引かず遅延 (Standard 移行後の網羅率 100% を根拠に) |
| 2026-10-25 | legacy 行は投入しない。importer 専用ロールは作らない |
| 2026-10-25 | 約定の正はログ行。JSON 数値・`outcome.result` は使わない |
| 2026-10-27 | Python 版との併用はしない (予算と分間上限の両方を超えるため)。11-04 に Python cron を停止 |

## 関連

- コード: `crates/ref_flow/src/lib.rs` (モジュール構成は doc コメント)、`crates/ref_flow/src/bin/ref_flow_import.rs` (移行に使った importer)、`crates/persistence/src/ref_flow.rs`、`crates/dex/src/ref_trade.rs`
- Python 版 (退役済み、2026-11-04 停止): `.tmp/ref_flow/collect.py`、`budget.py`、`PLAN_budget_v6.md`
- NearBlocks API: https://api.nearblocks.io/api-docs/
