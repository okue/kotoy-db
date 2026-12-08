# kotoy コマンド

`./gradlew :server:installDist` で `server/build/install/kotoy/bin/kotoy` ができます。サブコマンドは4つです。ふだんは `kotoy start` だけを使います。残りの3つは `kotoy start` が内部で使う部品で、[手で起動する](../guides/manual.md)ときにも使えます。

```text
kotoy start DIRECTORY [options]
kotoy node TOPOLOGY.json DIRECTORY REGION MEMBER
kotoy gateway TOPOLOGY.json REGION [MEMBER]
kotoy console TOPOLOGY.json PORT
```

引数の誤りや設定の誤りがあると、標準エラーに `kotoy: <理由>` を出して終了コード 1 で終わります。`kotoy --help` は使い方を出します。

## kotoy start

`DIRECTORY` のアカウントを起動します。全メンバーを `kotoy node` の子プロセスとして起動し、同じプロセスで Web コンソールを提供します。

```mermaid
flowchart LR
    S["kotoy start ./data"] --> N1["kotoy node … tokyo 1"]
    S --> N2["kotoy node … tokyo 2"]
    S --> N3["kotoy node … osaka 1 …"]
    S --- C["Web コンソール<br/>127.0.0.1:PORT"]
    B["ブラウザー"] -- HTTP --> C
```

| オプション | 既定値 | 意味 |
| --- | --- | --- |
| `--regions A,B,...` | `local` | リージョン名 |
| `--write-regions A,B,...` | `--regions` の先頭 | パーティションごとの書き込みリージョン。p0, p1, … に順に割り当て、足りなければ先頭から繰り返す |
| `--members 1\|3` | `1` | Raft グループごとのメンバー数 |
| `--partitions N` | `1`（`--write-regions` を渡すとその数） | 物理パーティションの数。`--write-regions` の数以上 |
| `--consistency LEVEL` | `session` | アカウントの整合性レベル。`strong`、`bounded`、`session`、`prefix`、`eventual` |
| `--rtt A/B=MS,...` | なし | リージョン間の擬似 RTT（ミリ秒）。`tokyo/osaka=10,tokyo/virginia=150` の形 |
| `--console-port PORT` | `0` | Web コンソールのポート。`0` は空いているポート |

- **新しいアカウント:** `DIRECTORY/topology.json` がなければ、上の6つのオプションから作ります。ポートは空いているループバックのポート、コンテナーは `orders`（パーティションキー `/customerId`）です。ほかの設定を使うには、先に [topology.json](topology.md) を書いておきます。
- **開き直し:** `topology.json` があれば、その設定で開きます。構成のオプションを渡すとエラーになります。
- **出力:** 全メンバーが `ready` を出し、全グループにリーダーが立つと、`{"ready":true,"console":"http://127.0.0.1:52981/","directory":"/home/me/data"}` を1行出します。
- **ログ:** メンバーの出力は `DIRECTORY/logs/<リージョン>-n<メンバー>.log` に追記します。
- **メンバーの操作:** コンソールの画面と `POST /api/processes` から、メンバーを停止（SIGKILL）・起動・一時停止（SIGSTOP）・再開（SIGCONT）できます。
- **終了:** SIGTERM・SIGINT で、コンソールを閉じ、全メンバーに SIGTERM を送って終わるのを待ちます（一時停止中のメンバーには先に SIGCONT を送ります）。`kotoy start` が SIGKILL で止まっても、メンバーはそれを検知して終わります。

## kotoy node

1つのリージョンの1メンバーを動かします。全物理パーティションの Raft グループに、メンバー番号 `MEMBER` として参加します。

| 引数 | 意味 |
| --- | --- |
| `TOPOLOGY.json` | アカウントの設定。[topology.json](topology.md) |
| `DIRECTORY` | このメンバーのデータディレクトリ。メンバーごとに別にする。再起動では同じものを渡す |
| `REGION` | `regions` の1つ |
| `MEMBER` | 1 からメンバー数まで |

- **出力:** 全グループのメンバーを起動したら、標準出力に `{"ready":true,"region":"tokyo","member":1}` を1行出します。ログは標準出力・標準エラーに続けて出ます。
- **複製:** パーティションごとに、そこが書き込みリージョンでないメンバーは、自分がリーダーのグループについて、書き込みリージョンの change feed を取り込みます。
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

別に起動したアカウントの [Web コンソール](../guides/console.md)を `http://127.0.0.1:PORT/` で提供します。`PORT` に 0 を渡すと空いているポートを選びます。`kotoy start` は同じコンソールを自分で提供するので、これは不要です。

- **出力:** 待ち受けを始めると `{"ready":true,"url":"http://127.0.0.1:8080/"}` を1行出します。
- **待ち受け:** `127.0.0.1` だけです。`Host` と `Origin` が自分以外の要求は 403 で拒否します。
- **メンバーの操作:** `kotoy console` はメンバーのプロセスを持たないので、画面から停止・起動はできません（`/api/processes` は `available: false`）。操作したいときは `kotoy start` で起動します。

| HTTP API | 内容 |
| --- | --- |
| `GET /api/account` | リージョン、パーティション数、メンバー数、コンテナー、整合性レベル、RTT、操作の可否 |
| `GET /api/status` | 全パーティション × 全リージョン × 全メンバーの LSN、global、ack、Raft のロール・term・commit。1秒で答えないメンバーは `{"error":"unreachable"}` |
| `GET /api/feed?partition=&region=&limit=` | 1メンバーが持つ change feed の直近 `limit` 件（最大 50） |
| `POST /api/execute` | `{"region": …, "op": …}` をそのリージョンのゲートウェイで実行する。`op` は書き込み・読み取り・クエリ・`session`・`clear_session`。`"trace": true` を付けると、ゲートウェイの各段階（行き先、答えたメンバー、時刻）を `trace` として返す |
| `GET /api/trace?partition=&lsn=` | 全リージョン × 全メンバーについて、その LSN を適用した時刻（`appliedAt`）と global LSN が届いた時刻（`globalAt`）。時刻はエポックからのミリ秒。古くて記録が残っていなければ `null` |
| `GET /api/processes`・`POST /api/processes` | メンバーのプロセスの状態と操作（`{"region", "member", "action": "stop" \| "start" \| "pause" \| "resume"}`）。`kotoy start` のコンソールだけ |

この API は `kotoy start` と `kotoy console` で共通です。POST は `Content-Type: application/json` だけを受け付け（それ以外は 415）、本文は 512 KiB までです。
