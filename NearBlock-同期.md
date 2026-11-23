# NearBlock 同期

NearBlocks API から Ref Finance (`v2.ref-finance.near`) のスワップフローを収集し、mpg (zaciraci-mpg) に保存する仕組みの運用情報をまとめる。

実装は `crates/ref_flow` (Rust、backend プロセス内の cron タスク)。前身はローカル Mac の cron で動く Python コレクタ `.tmp/ref_flow/collect.py`。

## 現在の状態

| 項目 | 状態 | 更新日 |
|---|---|---|
| Rust コレクタ | 1.5.1 で安定稼働 (fly v30)。11-06 以降は 30 分サイクルの欠落なし。最後の `RateLimited` は 11-05 04:02 UTC (1.5.0) で、1.5.1 以降は 429 ゼロ・cooldown なし。pending 0 / 隔離 0、日別 enrich 率 100%、未消化 gap 0。最新レシートは 11-23 01:59 UTC。詳細は「監視」の稼働確認 | 2026-11-23 |
| 本番 (fly.io) | 1.5.1 デプロイ済み (fly release v30、タグ `1.5.1`、11-05 11:48 UTC)。1.5.0 は v29。migration 2 本適用済みで `ref_flow_*` 6 テーブル作成確認 (全て 0 行)。`REF_FLOW_ENABLED=true` を 12:21 UTC に投入。初回サイクル 12:30 UTC 成功。13:00 UTC サイクルで実データ取り込み (12 ページ 300 レシート / 282 tx enrich / 224 約定、93 秒、429 なし)。同一窓の Python 実数 300 件と完全一致 | 2026-11-04 |
| fly secret `NEARBLOCKS_API_KEY` | 設定済み (app は再起動し healthy、現行イメージに collector は未搭載) | 2026-11-04 |
| Python cron | 停止 (2026-11-04 13:08 UTC に crontab 行をコメントアウト)。最終 run は 13:00 UTC。raw アーカイブはこの run で確定 | 2026-11-04 |
| 429 対策 | PR [#7](https://github.com/fathens/zaciraci/pull/7) を develop にマージ (7e8ce44)。1.5.1 として release・deploy 済み (fly v30、11:48 UTC)。初回サイクル (12:00 UTC) で 429 なし、enrich は日内ペーシングの予算上限で停止 (stop=Budget) = 設計どおり | 2026-11-05 |
| 既存データ移行 | **完了** (apply 11-05 12:27 UTC、fee 後始末 11-05 15:20 UTC)。本番: receipts 7,360,337 / txs 3,195,117 (pending 0) / trades 3,121,759、fee 付き 996,446 (10-06 以降のみ)。日別網羅率 100% | 2026-11-05 |
| 本番データ量 | receipts 8,336,981 / txs 3,744,552 / trades 3,647,910 (09-10〜)。3 表合計 約 6.5 GB (receipts 3.2 GB / txs 0.8 GB / trades 2.4 GB)、DB 全体 17 GB。mpg クラスタ ID は `k1v53ol527k08q6p` (旧 `z7y24ody2gmogqd1` は `fly mpg list` に出ない) | 2026-11-23 |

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

実測 (2026-11-06〜11-22、fly 上の Rust コレクタ): 日次 15k〜54k リクエスト (forward 1.2k〜2.1k、残りは enrich)。成功 tx は 14k〜52k/日で、日による振れが大きい。31 日合計は 66.6 万で月間壁 360 万の 18%。backlog 消化が終わったため、日次上限 113k に対して常に 5 割以上の余裕がある。

## カットオーバー手順 (Python cron → fly.io)

方針 (2026-10-27 決定): **併用はしない**。理由は 2 つ。両者の台帳が独立で合計 137k/日では月間壁を約 17 日で突破すること、同じ :00/:30 に両者が 420/分で enrich すると 500/分を超えて毎サイクル 429 → 55 分 cooldown になること。

分単位の同時性は不要。守るのは順序だけ。Rust の `since_ns` は初回サイクル時刻で初期化されるので、Python を先に止めると停止から起動までのレシートがどちらにも残らない。

1. PR を develop にマージし、`fly secrets set NEARBLOCKS_API_KEY=...` を設定して deploy。
2. config_store で `REF_FLOW_ENABLED=true`。`ref_flow_runs` に `fwd` 行が記録されたことを確認。
3. 都合のよいタイミングでローカルの crontab から collect.py の行を外す。1〜2 サイクル重なるのは許容 (二重消費は数千リクエスト、429 が出ても両方自力で復帰)。
4. Python 停止後、raw アーカイブが確定したら importer を dry-run → `--apply`。Rust 稼働中でも安全 (tx 行ロックで直列化、importer は pending の tx にだけ書く)。
5. Python 側の `budget.py` は変更不要。cap も 113000 のまま。

逆順 (Python 停止 → Rust 起動) にしたい場合は、`ref_flow_collector_state` に Python の watermark (`state.json` の `forward.receipts` 秒 → ns) を入れた行を事前に INSERT する。

## 既存データ移行 (importer)

importer は `--raw-dir` の全ファイルをメモリに展開する (1 日分 96 ファイルで RSS 約 3 GB、21 秒)。アーカイブ全体 (7,105 ファイル、4.9 GB) を一括では流せないので、キャプチャ日ごとに回すラッパー `.tmp/ref_flow/import_days.sh` を使う。

```
makers --makefile .tmp/ref_flow/Makefile.toml build    # release の importer をビルド
makers --makefile .tmp/ref_flow/Makefile.toml dry      # dry run (全日、日別チャンク)
makers --makefile .tmp/ref_flow/Makefile.toml apply    # 本番へ書込み
makers --makefile .tmp/ref_flow/Makefile.toml verify   # watcher で件数と直近 run 行を表示
# dry / apply は import_days.sh の引数をそのまま受ける (--from YYYYMMDD --to YYYYMMDD など)。
# 日ごとの done マーカー (import/done/<mode>/) で再開可。importer は冪等。
```

`apply` (`import_apply.sh`) はパスワードを扱わない。`fly mpg connect -u fly-user` を裏で開いたまま (psql は FIFO 待ち)、flyctl が psql に渡した接続 URI を psql の引数から読み取り、同じ proxy (127.0.0.1:16380) に importer を接続する。終了時に FIFO を閉じてセッションを畳む。`--check` で接続だけ確認できる (URI はマスク表示)。ポート 16380 が使用中なら開始しない。

- `--since/--until` は 09-10〜当日の広域で固定する。enrich ファイルには Python のバックログ由来で数週間前の tx が混ざるため、ファイルの日付ではなく行の日付で採否を決める。
- 日付順に処理し、各 run の中でも receipts → enrich の順に書くので、enrich 対象の tx 行は必ず先に存在する。
- state / ledger / runs は触らない。
- 書込速度: receipts はチャンク INSERT で 30 万行 / 2.5 分。enrich は 1 tx ずつだと proxy 越しで約 2.6 tx/s (09-19 の 47,627 tx が 40 分で終わらず timeout) → `record_enrichment_batch` (500 tx を 1 トランザクション・3 文) と `lookup_pool_fees_at` (チャンクの pool をまとめて 1 クエリ) で 1 日 2 分程度に短縮 (2026-11-05)。
- pool_info のスナップショットは 2026-10-06 以降しか無いので、それ以前の約定には fee_bps が付かない (NULL)。
- **後始末 (2026-11-05 のレビューで判明)**: 09-10〜10-22 分の apply は「チャンク最大時刻の fee」で書かれた。修正後の意味論 (各約定の block_time) に揃えるには、(1) `block_time < '2026-10-06' AND fee_bps IS NOT NULL` の trades (853,618 行) の fee_bps を NULL に更新 (`.tmp/ref_flow/import/fee_cleanup.sql`)、(2) 10-06 以降は pool_info で total_fee が変わった pool が 0 件 (11-05 確認、全件走査 3.6 分) なので正しい値のまま。(1) は 11-05 15:20 UTC に実施済み (残件 0 を確認)。
- **apply 実績 (11-05)**: 6 スライス (背景実行の 2 時間上限で分割)、receipts 挿入 6,891,610、enrich 記録 2,956,773 (trades 2,891,115)、live/先行分 skip 210,244、09-10 以前の tx 876,128 は not_in_frame。Python が長期間 backlog を enrich していたため、import 後の collector の pending は約 1 万件に収束。
- Startup 期 (09-10〜09-19) は Python が sampling していたため大半の tx が未 enrich のまま入る → collector の pending が約 95 万件に増え、日次予算 (約 10 万件/日) で順次消化される。1.5.0 の 5 req/s では毎サイクル 429 → cooldown になるので 1.5.1 (PR #7) の deploy が前提。

- 投入するのは receipts / txs / trades のみ。Python の `enriched` データは `OnlyIfPending` (fly 側の行が勝つ)。
- legacy 行 (08-29〜09-09、メタデータ欠落) は投入しない (ユーザ決定)。
- 1 日分 (2026-10-24) の dry run 結果: reject 0、約定 14,877 件。Python `trades.csv` 比で matched 13,433、new_here 1,432 (+10.6%、near_withdraw / swap+withdraw batch / 入れ子 client_echo の回収)、mismatched 12 (全件 split 経路の集計規約差)。
- Python が enrich しきれなかったバックログは importer 後に fly 側の pending となり、Rust が引き続き消化する。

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

読み取り専用ロール `watcher` で接続する。SQL は標準入力から流せる。クラスタ ID は `fly mpg list -o f-athens` で確認する (11-05 時点の `z7y24ody2gmogqd1` から変わっている)。

```
printf '%s\n' "SELECT ..." | fly mpg connect k1v53ol527k08q6p -u watcher -d fly-db
```

ローカルの proxy ポートは 16380 固定なので、他の `fly mpg connect` / importer と同時には開けない。ログは `fly logs -a zaciraci --no-tail` を `ref_flow` で絞る (`cycle start` / `forward done` / `enrich done` / `cycle done`)。

```sql
-- サイクル欠落 (fwd の間隔が 40 分超)
SELECT prev, run_at, run_at - prev AS gap
  FROM (SELECT run_at, lag(run_at) OVER (ORDER BY run_at) AS prev
          FROM ref_flow_runs WHERE stream = 'fwd') s
 WHERE run_at - prev > interval '40 min';

-- 日別・stream 別の集計 (429 の有無)
SELECT run_at::date AS day, stream, count(*) AS passes, sum(credits) AS credits, sum(http429) AS http429
  FROM ref_flow_runs GROUP BY 1, 2 ORDER BY 1 DESC, 2;
```

### 稼働確認 2026-11-23 (02:13 UTC)

| 観点 | 結果 |
|---|---|
| プロセス | fly v30 (1.5.1)、machine started、ヘルスチェック passing |
| 鮮度 | 最新レシート 01:59 UTC、最終成功サイクル 02:01 UTC |
| サイクル欠落 | 11-06 以降なし (fwd は毎日 48 パス) |
| 429 / cooldown | `stop=RateLimited` は 11-04 15:02〜11-05 04:02 UTC の 10 回のみ (1.5.0)。1.5.1 以降は `http429` が全パス 0。`cooldown_until` は 11-05 04:57 UTC のまま |
| enrich | pending 0、隔離 0。11-06 以降の途中停止は 11-21 04:25 UTC の `stop=Deadline` 1 回のみ (候補 3,720 中 3,589 を処理、残りは次サイクルで消化) |
| gap | 未消化 0。forward が 100 ページ上限に達したのは 7 回 (11-10 ×2、11-14、11-15、11-20 ×2、11-21)。いずれも同じサイクル内の gap パスで閉じた (`closed=1`) |
| 予算 | 当日 1,436 / 113,000、31 日合計 665,507 / 3,600,000 |

- 11-12 と 11-15 は enrich パスが 47 回 (fwd は 48 回)。原因は未調査。該当日の tx は後続サイクルで全件 enrich 済みで、データへの影響はない。
- `.tmp/ref_flow/Makefile.toml` の `verify` タスクは旧クラスタ ID `z7y24ody2gmogqd1` を指したまま (要修正)。

## 決定の記録

| 日付 | 決定 |
|---|---|
| 2026-10-25 | 生 JSON は DB に入れない。正規化 3 テーブル + 状態 3 テーブル |
| 2026-10-25 | sampling 廃止、全件 enrich。超過時は間引かず遅延 (Standard 移行後の網羅率 100% を根拠に) |
| 2026-10-25 | legacy 行は投入しない。importer 専用ロールは作らない |
| 2026-10-25 | 約定の正はログ行。JSON 数値・`outcome.result` は使わない |
| 2026-10-27 | 併用せず、deploy と同時に Python cron 停止 (順序は Rust 先) |

## 関連

- コード: `crates/ref_flow/src/lib.rs` (モジュール構成は doc コメント)、`crates/ref_flow/src/bin/ref_flow_import.rs` (importer の使い方)、`crates/persistence/src/ref_flow.rs`、`crates/dex/src/ref_trade.rs`
- Python 版 (退役予定): `.tmp/ref_flow/collect.py`、`budget.py`、`PLAN_budget_v6.md`
- NearBlocks API: https://api.nearblocks.io/api-docs/
