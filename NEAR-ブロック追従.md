# NEAR ブロック追従

NEAR mainnet のブロック生成をリアルタイム (秒単位) で追い、Ref Finance (`v2.ref-finance.near`) 宛レシートの発生を即時に受け取る仕組みの検討記録。2026-11-23 の調査結果と各サービスの比較、採用方針をまとめる。

現行の取得経路は pool_info / token_rates が 15 分 cron、[[NearBlock 同期]] が 30 分 cron + NearBlocks の索引遅延で、いずれも分単位の遅延がある。本ページの方式はこれを約 2 秒にする。

## 現在の状態

| 項目 | 状態 | 更新日 |
|---|---|---|
| 実装 | 未着手 (検討完了、方式は neardata.xyz ポーリングに決定) | 2026-11-24 |
| 用途 | ライブ専用トリガー。履歴の正は引き続き [[NearBlock 同期]] | 2026-11-24 |

## 比較したサービス・方式

| 方式 | 状況 (2026-11-23) | 評価 |
|---|---|---|
| FastNEAR NEAR Data API (`mainnet.neardata.xyz`) を高さ +1 で逐次取得 | 確定ブロック age 中央値 2.3 s、1 リクエストで全シャードの receipt と実行結果が揃う。無料・認証不要 | 採用 |
| 同 API の optimistic (`/v0/block_opt/{h}`) | age 1.4 s で約 1 秒速い。未生成高さは 404 (待ってくれない)、orphan されたブロックのイベントは取り消せない | 第 2 段階 |
| JSON-RPC `block` + `chunk` ポーリング | fastnear RPC の optimistic は age 0.6 s で最速。だが 10 シャードなので 1 ブロック 11 コール、毎分 ~1,000 req で無料枯渇 | 不採用 |
| NEAR Lake Framework (AWS S3) | 2026-03-24 に新規ブロックの書き込み停止 (Aurora が保守終了)。公式が neardata を後継に指名 | 終了 |
| nearcore Indexer Framework | フルノードを自前運用する前提 | 過大 |
| ベンダー WebSocket (NOWNodes、Chainstack 等) | 有料。NEAR に公式の push 購読は存在せず、near/devex issue #30 でも「全て polling」と整理されている | 不採用 |
| `near-lake-framework` 0.8 beta の FastNear バックエンド、`inindexer` 8.0 | 中身は neardata ポーリングのラッパ。`near-primitives` 0.38 を引き込み blockchain クレートの 0.34 と二重化する | 不採用 (自前ループで足りる) |

## NEAR Data API (neardata.xyz)

公式: https://docs.fastnear.com/neardata 、サーバ実装: https://github.com/fastnear/neardata-server

### エンドポイント

| パス | 内容 |
|---|---|
| `/v0/last_block/final` | 最新の確定ブロックへリダイレクト。即時に返る |
| `/v0/last_block/optimistic` | 最新の optimistic ブロックへリダイレクト |
| `/v0/block/{h}` | 確定ブロック。存在しない高さは `null`。**未生成でも先頭に近ければ生成まで待って返す** |
| `/v0/block_opt/{h}` | optimistic ブロック。未生成は 404 |
| `/v0/block/{h}/headers`, `/chunk/{shard}`, `/shard/{shard}` | 部分取得 |

### 制限

- 認証不要。レート制限は IP あたり 180 req/分、帯域 1 Gbps 共有。
- ブロック間隔は約 0.6 秒なので、追従だけで毎分 ~100 req (上限の 55%)。
- サブスクリプション API キーは `?apiKey=` クエリで渡す。`Authorization: Bearer` は `last_block` のリダイレクトで落ちて未認証になる。
- 公式に「ストリーミングではなくポーリング API」と明記。推奨は「最新確定高さから +1 ずつ取得し、応答を待つ」ループ。

### 実測 (2026-11-23、ローカル Mac から)

| 計測 | 結果 |
|---|---|
| `/v0/block/{h}` 逐次 20 ブロック | age min 1.5 s / 中央値 2.3 s / max 3.3 s、平均待ち 0.6 s、平均 110 KB |
| `/v0/last_block/final` 5 回 | age 2.0〜2.8 s |
| `/v0/last_block/optimistic` | age 1.4 s |
| 未生成高さ (+2, +5) | 0.8 s / 1.6 s 待って返る。受信時 age 2.4 s |
| RPC `block` final (free.rpc.fastnear.com) | age 2.6 s (neardata と同等、API 側のオーバーヘッドなし) |

### ブロック JSON の構造

`{ block: { header, ... }, shards: [ { shard_id, chunk, receipt_execution_outcomes, state_changes } ] }`。

`receipt_execution_outcomes[]` の要素:

- `receipt.receiver_id`, `receipt.predecessor_id`, `receipt.receipt_id`
- `receipt.receipt.Action.actions[].FunctionCall.{method_name, args(base64), deposit, gas}`
- `execution_outcome.outcome.{logs, status, receipt_ids, executor_id}`

Ref のスワップは `method_name == "swap"` と `logs` の `Swapped {in} {token_in} for {out} {token_out}` で判別でき、`crates/ref_flow/src/parse.rs` の `parse_ref_receipt` が必要とする情報は全て含まれる。実ブロック 1 件で receipt_execution_outcomes 13 件中 Ref 宛 2 件を確認。

NearBlocks のレシートツリーとの差は 2 点: シャード毎のフラット列である (入れ子ではない) こと、receipt に tx_hash が無いこと (tx は 1〜2 ブロック後に別シャードで実行される)。ライブ専用で DB に書かない方針なので tx_hash は不要。

## 設計案 (ライブ専用)

1. 起動時に `last_block/final` で先頭高さ h を取得。状態はプロセス内メモリのみ。
2. `GET /v0/block/{h+1}` を繰り返す。未生成なら API 側が待つ。
3. 受信ブロックの `timestamp_nanosec` から age を計算し、閾値 (例 5 秒) 超なら遅れと判定して `last_block/final` に再同期する。間のブロックは追いかけない。
4. `null` は飛ばし高さとして h+1 続行。ネットワーク失敗はバックオフ後に 3 の再同期。
5. Ref 宛レシートを抽出して `tokio::sync::broadcast` で配信。消費側が遅れても `Lagged` で捨てるだけでストリームは止まらない。

置き場は blockchain と独立の新クレート `crates/block_stream`、依存は reqwest + serde_json。

## 決定の記録

| 日付 | 決定 |
|---|---|
| 2026-11-23 | 方式は neardata.xyz の確定ブロック逐次ポーリング。RPC `block`+`chunk` はコール数で無料枯渇、Lake は終了、WebSocket は公式に存在しないため |
| 2026-11-24 | 停止中のバックフィルは不要。目的は現時点の最新を受け取ることのみ。履歴の正は NearBlock 同期に任せ、カーソル永続化・gap 管理・tx_hash マップ・trade 書き込みを設計から外す |
| 2026-11-24 | optimistic 追従は第 2 段階。発注トリガーに使う間は orphan 取り消し不可のリスクを避け final で始める |
| 2026-11-24 | `fastnear-neardata-fetcher` / `inindexer` は使わず自前ループ。near-primitives の二重化を避けるため |

## 関連

- [[NearBlock 同期]] — 履歴の正となる既存の収集経路
- `crates/blockchain/src/jsonrpc/endpoints.md` — RPC プロバイダ 20 社の調査 (2025-10)
- https://docs.near.org/data-infrastructure/lake-framework/near-lake — Lake 終了の告知
- https://github.com/near/devex/issues/30 — push 購読が無いことの議論
