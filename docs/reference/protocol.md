# ドライバーのプロトコル

`kotoy driver` は、標準入力から1行1つの JSON 要求を読み、標準出力に1行1つの応答を書きます。要求は1件ずつ順に処理します。Python の `Client` は、このプロトコルを呼ぶ薄いラッパーです。

```text
← {"ready":true}                                       起動したとき
→ {"op":"read","container":"orders","id":"o1","partition_key":"c1"}
← {"result":{"item":{...},"lsn":7,"epoch":0,"member":2,"session":{"0":{"epoch":0,"lsn":7}}}}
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
- **`request_id`:** UUID の文字列。省くとドライバーが毎回新しく作る（再送しても重複を防げない）。
- **`ops`:** `{"op": "create" | "upsert" | "replace", "doc", "if_match"}` か `{"op": "delete", "id", "partition_key", "if_match"}` の配列（1〜100個）。各操作のパーティションキーは、バッチの `partition_key` と同じ値にする。同じアイテムは1回まで。

```json
{"status": "ok", "lsn": 42, "epoch": 0, "items": [{"id": "o1", "customerId": "c1", "total": 30, "_lsn": 42, "_ts": 1796677254223}], "session": {"0": {"epoch": 0, "lsn": 42}}}
{"status": "precondition_failed", "results": ["precondition_failed"], "lag": null}
```

| `status` | 意味 |
| --- | --- |
| `ok` | 確定した。`lsn` は書き込みの LSN、`epoch` は書き込んだときの epoch、`items` は操作ごとに書いたアイテム（削除は `null`） |
| `conflict` | `create` の対象がすでにある |
| `not_found` | `replace`・`delete` の対象がない |
| `precondition_failed` | `if_match` が対象の `_lsn` と違う |
| `throttled` | Bounded staleness の上限を超えて遅れているリージョンがあり、`throttleTimeoutMs` の間に追いつかなかった。`lag` に `{"versions", "millis"}` |
| `not_write_region`・`fenced` | 書き込みリージョンが移った・移っている途中で、ドライバーが 30 秒再試行しても書き込めなかった |
| `no_lease` | 書き込みリージョンがコントロールプレーンからリースを借りられず、ドライバーが 30 秒再試行しても書き込めなかった（[書き込みのリース](../architecture/multi-region.md#書き込みのリース)） |

`ok` 以外では何も書きません。`results` は操作ごとの判定で、`conflict`・`not_found`・`precondition_failed` のときに入ります。ほかの status では `null` です。

## 読み取りとクエリ

| `op` | 必須の引数 | 任意の引数 | 結果 |
| --- | --- | --- | --- |
| `read` | `container`、`id`、`partition_key` | `consistency`、`member` | `{"item": アイテム or null, "lsn", "epoch", "member", "session"}` |
| `read_partition` | `container`、`partition_key` | `consistency`、`member` | `{"items": [...], "lsn", "epoch", "member", "session"}`。`id` 順 |
| `query` | `container`、`query` | `parameters`、`partition_key`、`consistency`、`member`、`max_item_count`、`continuation` | `{"items", "continuation", "partitionKey", "partitions", "members", "indexes", "scanned", "requests", "session"}` |

- **`consistency`:** アカウントのレベル以下。省くとアカウントのレベル。
- **`member`:** Consistent prefix と Eventual で読むメンバー（そのリージョンのメンバー番号）。応答しなければ次のメンバーを試す。
- **`lsn`・`epoch`:** どの LSN の状態を読んだか。強制フェイルオーバーの後は、同じ LSN が epoch ごとに別の書き込みを指すことがある。epoch e の履歴は、epoch e-1 の履歴の e の開始 LSN までと、その後に e で書いた分である。[強制フェイルオーバーと取り消し](../architecture/multi-region.md#強制フェイルオーバーと取り消し)
- **`member`（結果）:** 答えたメンバーの番号。
- **`parameters`:** `[{"name": "@x", "value": 1}]` か `{"@x": 1}`。名前は `@` で始まる。
- **`partitionKey`（結果）:** 1つの論理パーティションに絞れたときの値。絞れなければ `null`。
- **`partitions`・`members`（結果）:** このページで読んだ物理パーティションごとに、最後の要求が読んだ LSN と答えたメンバー。並べ替えのないクエリは、ページが埋まると残りのパーティションを読まない。
- **`indexes`・`scanned`・`requests`（結果）:** 物理パーティションごとに、使ったインデックスのパス（使わなければ `null`）、読んだアイテムの数、メンバーへの要求の数。メンバーは1回に最大 1,000 件を読むので、それより多いパーティションは要求が増える。
- **`max_item_count`:** 1ページの行数の上限。正の整数。省くと全部の行を1ページで返す。
- **`continuation`:** 前のページの応答の `continuation`。そのページの続きを返す。結果の `continuation` は次のページのトークンで、最後のページでは `null`。同じ `container`・`query`・`parameters`・`partition_key` の要求にだけ渡せる。

SQL の構文は [SQL クエリ](../guides/sql.md)、実行の流れは[クエリの実行](../architecture/query.md)にあります。

## セッションと状態

| `op` | 引数 | 結果 |
| --- | --- | --- |
| `session` | — | セッショントークン `{"物理パーティション番号": {"epoch", "lsn"}}`。書いた・読んだ最大の epoch と LSN |
| `set_session` | `token` | 渡したトークンと今のトークンを、epoch と LSN それぞれの大きい方にそろえ、結果のトークンを返す |
| `clear_session` | — | トークンを空にして返す |
| `status` | — | 物理パーティションごとに `{リージョン: {"lsn", "global", "mode", "acks", "applied", "epoch", "fenced", "feedStart", "lost", "member"}}` の配列。答えないリージョンは `{"error": …}`。項目は[状態を確認する](../guides/python.md#状態を確認する) |
| `ready` | `timeout_ms`（既定 60000） | 全リージョンの全グループにリーダーが立つまで待ち、`{"ready": true}` |

## 上限と時間

| 項目 | 値 |
| --- | --- |
| キー（コンテナー名・パーティションキー・id） | UTF-8 で 64 KiB |
| 1つの要求のアイテムの JSON の合計（UTF-8） | 256 KiB |
| 1つの Raft 命令 | 512 KiB |
| 1つの書き込みの操作 | 1〜100個。同じアイテムは1回まで |
| `if_match` | 1以上の整数 |
| Raft への要求の待ち時間 | 3秒 × 最大6回（リーダーが交代すれば次のメンバーへ）。それでも届かない書き込みは、構成を読み直しながら 30 秒送り直す。30 秒を過ぎた後も最後の要求の待ちが続くので、エラーが返るまでは 30〜50 秒 |
| 1メンバーへの読み取りの待ち時間 | 2秒。応答しなければ次のメンバーを試し、そのメンバーを5秒間後回しにする |
| Session の読み取り | 自リージョンで2秒待っても追いつくメンバーがなければ、書き込みリージョンで読む |
| Strong の待ち | `strongTimeoutMs`（既定 10 秒） |
| Bounded の再試行 | `throttleTimeoutMs`（既定 10 秒） |
| 1回の `doc_read` で読むアイテム | 1,000 件。残りがあれば続きを要求する |

上限を超えた書き込み（キー、JSON の合計、操作の数、同じアイテムの重複）は、書き込みリージョンのリーダーが命令をログに入れる前に拒否します。ドライバーはそれを答えのない失敗と区別できないので、上の再試行を経て 30〜50 秒後に `Failed RaftClientRequest …` で失敗します。送り直しても成功しません。
