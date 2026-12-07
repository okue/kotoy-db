# kotoy コマンド

`./gradlew :server:installDist` で `server/build/install/kotoy/bin/kotoy` ができます。サブコマンドは3つです。どれも同じ `topology.json` を読みます。

```text
kotoy node TOPOLOGY.json DIRECTORY REGION MEMBER
kotoy gateway TOPOLOGY.json REGION [MEMBER]
kotoy console TOPOLOGY.json PORT
```

引数の誤りや設定の誤りがあると、標準エラーに `kotoy: <理由>` を出して終了コード 1 で終わります。`kotoy --help` は使い方を出します。

## kotoy node

1つのリージョンの1メンバーを動かします。全物理パーティションの Raft グループに、メンバー番号 `MEMBER` として参加します。

| 引数 | 意味 |
| --- | --- |
| `TOPOLOGY.json` | アカウントの設定。[topology.json](topology.md) |
| `DIRECTORY` | このメンバーのデータディレクトリ。メンバーごとに別にする。再起動では同じものを渡す |
| `REGION` | `regions` の1つ |
| `MEMBER` | 1 からメンバー数まで |

- **出力:** 全グループのメンバーを起動したら、標準出力に `{"ready":true,"region":"tokyo","member":1}` を1行出します。ログは標準出力・標準エラーに続けて出ます。
- **複製:** 書き込みリージョン以外のメンバーは、自分がリーダーのグループについて、書き込みリージョンの change feed を取り込みます。
- **終了:** SIGTERM・SIGINT で、取り込みを止めてからグループを閉じます。SIGKILL で止めても、確定済みの書き込みは失われません。
- **ディレクトリの中身:** `p<番号>/kotoy-raft-v1`（グループ ID・メンバー番号・ポート。開くときに設定と照合する）、`p<番号>/log/`（Raft ログ）、`p<番号>/replica…`（RocksDB）。[ストレージ](../architecture/storage.md#メンバーのディレクトリ)

## kotoy gateway

1つのリージョンのクライアントセッションを、標準入出力の JSON Lines で提供します。Python の `Client` はこれを子プロセスとして起動します。

| 引数 | 意味 |
| --- | --- |
| `TOPOLOGY.json` | アカウントの設定 |
| `REGION` | このセッションのリージョン。読み取りはこのリージョンで行う |
| `MEMBER` | 最初に問い合わせるメンバー（既定 1）。Session の読み取りを始めるメンバーと、Consistent prefix で読むメンバーになる |

- **出力:** 起動すると `{"ready":true}` を1行出します。そのあと、入力1行ごとに `{"result": …}` か `{"error": "…"}` を1行返します。[ゲートウェイのプロトコル](protocol.md)
- **終了:** 標準入力が閉じると終わります。
- **セッション:** セッショントークンはプロセスごとに持ちます。プロセスを起動し直すと空になります。

## kotoy console

[Web コンソール](../guides/console.md)を `http://127.0.0.1:PORT/` で提供します。`PORT` に 0 を渡すと空いているポートを選びます。

- **出力:** 待ち受けを始めると `{"ready":true,"url":"http://127.0.0.1:8080/"}` を1行出します。
- **待ち受け:** `127.0.0.1` だけです。`Host` と `Origin` が自分以外の要求は 403 で拒否します。
- **メンバーの操作:** 環境変数 `KOTOY_CONTROL_URL`（`127.0.0.1` の http URL）と `KOTOY_CONTROL_TOKEN` があると、画面からメンバーの停止・起動・一時停止・再開ができます。コンソールは要求をこの URL に中継するだけで、プロセスを持ちません。`LocalAccount.console()` が両方を設定します。

| HTTP API | 内容 |
| --- | --- |
| `GET /api/account` | リージョン、パーティション数、メンバー数、コンテナー、整合性レベル、RTT、操作の可否 |
| `GET /api/status` | 全パーティション × 全リージョン × 全メンバーの LSN、global、ack、Raft のロール・term・commit。1秒で答えないメンバーは `{"error":"unreachable"}` |
| `GET /api/feed?partition=&region=&limit=` | 1メンバーが持つ change feed の直近 `limit` 件（最大 50） |
| `POST /api/execute` | `{"region": …, "op": …}` をそのリージョンのゲートウェイで実行する。`op` は書き込み・読み取り・クエリ・`session`・`clear_session` |
| `GET /api/processes`・`POST /api/processes` | メンバーのプロセスの状態と操作（`{"region", "member", "action": "stop" \| "start" \| "pause" \| "resume"}`） |

POST は `Content-Type: application/json` だけを受け付け（それ以外は 415）、本文は 512 KiB までです。
