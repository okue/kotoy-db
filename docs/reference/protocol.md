# ゲートウェイのプロトコル

`kotoy gateway` は、標準入力から1行1つの JSON 要求を読み、標準出力に1行1つの応答を書きます。要求は1件ずつ順に処理します。Python の `Client` はこのプロトコルの薄い包みです。

```text
← {"ready":true}                                       起動したとき
→ {"op":"read","container":"orders","id":"o1","partition_key":"c1"}
← {"result":{"item":{...},"lsn":7,"member":2,"session":{"0":7}}}
→ {"op":"read","container":"nope","id":"o1","partition_key":"c1"}
← {"error":"Unknown container nope"}
```

- **成功:** `{"result": …}`。書き込みの拒否（`conflict` など）も、`result.status` で返す成功の応答です。
- **失敗:** `{"error": "理由"}`。不正な要求、時間切れ、リーダーがいないなど。
- **書き込みの再送:** `request_id` が同じ要求は、二重に適用されず、初回の結果が返ります。

## 書き込み

| `op` | 必須の引数 | 任意の引数 |
| --- | --- | --- |
| `create` | `container`、`doc` | `request_id` |
| `upsert` | `container`、`doc` | `if_match`、`request_id` |
| `replace` | `container`、`doc` | `if_match`、`request_id` |
| `delete` | `container`、`id`、`partition_key` | `if_match`、`request_id` |
| `batch` | `container`、`partition_key`、`ops` | `request_id` |

- **`doc`:** 文字列の `id` と、パーティションキーのパスに文字列の値を持つ JSON オブジェクト。`_lsn` と `_ts` は無視して付け直す。
- **`if_match`:** 整数。対象の `_lsn` がこれと違えば `precondition_failed`。
- **`request_id`:** UUID の文字列。省くとゲートウェイが毎回新しく作る（再送しても重複を防げない）。
- **`ops`:** `{"op": "create" | "upsert" | "replace" | "delete", "doc" | "id", "if_match"}` の配列。全操作が `partition_key` と同じパーティションキーを持つ。

```json
{"status": "ok", "lsn": 42, "items": [{"id": "o1", "customerId": "c1", "total": 30, "_lsn": 42, "_ts": 1796677254223}], "session": {"0": 42}}
{"status": "precondition_failed", "results": ["precondition_failed"], "lag": null}
```

| `status` | 意味 |
| --- | --- |
| `ok` | 確定した。`lsn` は書き込みの LSN、`items` は操作ごとに書いたアイテム（削除は `null`） |
| `conflict` | `create` の対象がすでにある |
| `not_found` | `replace`・`delete` の対象がない |
| `precondition_failed` | `if_match` が対象の `_lsn` と違う |
| `throttled` | Bounded staleness の上限を超えて遅れているリージョンがあり、`throttleTimeoutMs` の間に追いつかなかった。`lag` に `{"versions", "millis"}` |
| `not_write_region` | 書き込みリージョンでないグループに届いた（設定の誤り） |

`ok` 以外では何も書きません。`results` は操作ごとの判定です。

## 読み取りとクエリ

| `op` | 必須の引数 | 任意の引数 | 結果 |
| --- | --- | --- | --- |
| `read` | `container`、`id`、`partition_key` | `consistency`、`member` | `{"item": アイテム or null, "lsn", "member", "session"}` |
| `read_partition` | `container`、`partition_key` | `consistency`、`member` | `{"items": [...], "lsn", "member", "session"}`。`id` 順 |
| `query` | `container`、`query` | `parameters`、`partition_key`、`consistency`、`member` | `{"items", "partitionKey", "partitions", "members", "session"}` |

- **`consistency`:** アカウントのレベル以下。省くとアカウントのレベル。
- **`member`:** Consistent prefix と Eventual で読むメンバー（1 からメンバー数）。応答しなければ次のメンバーを試す。
- **`lsn`:** どの LSN の状態を読んだか。
- **`member`（結果）:** 答えたメンバーの番号。
- **`parameters`:** `[{"name": "@x", "value": 1}]` か `{"@x": 1}`。名前は `@` で始まる。
- **`partitionKey`（結果）:** 1つの論理パーティションに絞れたときの値。絞れなければ `null`。
- **`partitions`・`members`（結果）:** 問い合わせた物理パーティションごとに、読んだ LSN と答えたメンバー。

SQL の構文は [SQL クエリ](../guides/sql.md)、実行の流れは[クエリの実行](../architecture/query.md)にあります。

## セッションと状態

| `op` | 引数 | 結果 |
| --- | --- | --- |
| `session` | — | セッショントークン `{"物理パーティション番号": LSN}` |
| `set_session` | `token` | 渡したトークンと今のトークンの大きい方にそろえ、結果のトークンを返す |
| `clear_session` | — | トークンを空にして返す |
| `status` | — | 物理パーティションごとに `{リージョン: {"lsn", "global", "mode", "acks", "applied"}}` の配列。答えないリージョンは `{"error": …}` |
| `ready` | `timeout_ms`（既定 60000） | 全リージョンの全グループにリーダーが立つまで待ち、`{"ready": true}` |

## 上限と時間

| 項目 | 値 |
| --- | --- |
| キー（コンテナー名・パーティションキー・id） | UTF-16 で 64 KiB |
| 1つの要求の文書の合計 | 256 KiB |
| 1つの Raft 命令 | 512 KiB |
| Raft への要求の待ち時間 | 3秒 × 最大6回（リーダーが交代すれば次のメンバーへ） |
| 1メンバーへの読み取りの待ち時間 | 2秒。応答しなければ次のメンバーを試し、そのメンバーを5秒間後回しにする |
| Session の読み取り | 自リージョンで2秒待っても追いつくメンバーがなければ、書き込みリージョンで読む |
| Strong の待ち | `strongTimeoutMs`（既定 10 秒） |
| Bounded の再試行 | `throttleTimeoutMs`（既定 10 秒） |
