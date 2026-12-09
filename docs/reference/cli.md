# kotoy コマンド

`./gradlew :server:installDist` で `server/build/install/kotoy/bin/kotoy` ができます。サブコマンドは5つです。

- **ふつうの起動:** 制御用のホストで `kotoy control`、メンバーを置く各ホストで `kotoy node` を動かします（[ホストに置いて起動する](../guides/README.md)）。
- **1台のマシン:** `kotoy start` が、コントロールプレーンと全メンバーをまとめて起動します（[1台のマシンで動かす](../guides/single-host.md)）。
- **部品:** `kotoy driver` は Python の `Client` が子プロセスとして起動するクライアントセッションで、`kotoy console` はコントロールプレーンを持たない Web コンソールです。

```text
kotoy control DIRECTORY --hosts R=HOST,... [options]
kotoy node ACCOUNT DIRECTORY REGION MEMBER [--bind HOST]
kotoy start DIRECTORY [options]
kotoy driver ACCOUNT REGION [MEMBER]
kotoy console ACCOUNT [--listen ADDRESS]
```

- **`ACCOUNT`:** コントロールプレーンの URL（`http://ctl:8080/`）か、このマシンにある `topology.json` のパスです。URL なら HTTP API から構成を読み、変化を long poll で受け取ります。コントロールプレーンが複数のレプリカを持つなら、`http://ctl-tokyo:8080/,http://ctl-osaka:8080/` のようにカンマで並べられます。答えないレプリカは飛ばし、構成に登録されたほかのレプリカにも問い合わせます。ファイルなら、ファイルの変化を見て読み直します。
- **トークン:** URL のコントロールプレーンがトークンを求めるときは、環境変数 `KOTOY_TOKEN` に入れておきます。

引数の誤りや設定の誤りがあると、標準エラーに `kotoy: <理由>` を出して終了コード 1 で終わります。`kotoy --help` は使い方を出します。

## kotoy control

`DIRECTORY` のアカウントのコントロールプレーンと Web コンソールを動かします。メンバーは起動せず、各ホストで `kotoy node URL …` を起動します。手順は[ホストに置いて起動する](../guides/README.md)にあります。コントロールプレーンは、フェイルオーバー（手動・自動）とメンバーの追加・削除を行い、結果を Raft のログに記録して `topology.json` に書き出します。

| オプション | 既定値 | 意味 |
| --- | --- | --- |
| `--hosts R=HOST,...` | 新しいアカウントでは必須 | 1メンバーにつき1項目を、メンバー番号の順に並べる。`tokyo=10.0.0.1,tokyo=10.0.0.2,osaka=10.0.1.1` の形。リージョンは最初に現れた順 |
| `--write-regions A,B,...` | 最初のリージョン | パーティションごとの書き込みリージョン。p0, p1, … に順に割り当て、足りなければ先頭から繰り返す |
| `--partitions N` | `1`（`--write-regions` を渡すとその数） | 物理パーティションの数（1〜64）。`--write-regions` の数以上 |
| `--consistency LEVEL` | `session` | アカウントの整合性レベル。`strong`、`bounded`、`session`、`prefix`、`eventual` |
| `--auto-failover SECONDS` | なし | コントロールプレーンから書き込みリージョンのリーダーが見えない状態（停止や分断）がこの秒数続くと、自動で別のリージョンへ書き込みを移す。なしでも、コンソールから手で移せる |
| `--indexes /PATH,...` | なし | `orders` コンテナーでセカンダリーインデックスを作るパス。`/status,/total` の形 |
| `--rtt A/B=MS,...` | なし | リージョン間の擬似 RTT（ミリ秒）。`tokyo/osaka=10,tokyo/virginia=150` の形。1台のマシンでリージョン間の距離を再現するためのもので、離れたホストでは付けない |
| `--listen [HOST:]PORT` | `127.0.0.1:0` | Web コンソールと HTTP API の待ち受け。`PORT` だけなら `127.0.0.1`、`0` は空いているポート。ほかのホストから使うなら `0.0.0.0:8080` など。ループバック以外では[トークン](#トークン)を求める |
| `--peers ID=HOST:PORT,...` | ループバックの1レプリカ | コントロールプレーンの全レプリカの Raft のアドレス。`1=10.0.0.9:7090,2=10.0.1.9:7090,3=10.0.2.9:7090` の形。全レプリカに同じ値を渡す |
| `--id ID` | `--peers` が1つならその番号 | `--peers` のうち、どれがこのレプリカか |
| `--site NAME` | `control` | このレプリカを置いたサイト（`tokyo`、`witness` など）。ネットワーク分断の注入とコンソールの表示に使う |

- **アドレス:** メンバーは物理パーティションごとに1つのポートを使います。`HOST` だけなら 7100 から連番で、同じホストの2つ目のメンバーはその続きです。`HOST:PORT` なら `PORT` から連番です。ループバックのホストには空いているポートを選びます。
- **出力:** 待ち受けを始めると、各メンバーを起動するコマンドを示し、`{"ready":true,"console":…,"directory":…,"token":…,"replica":…,"site":…}` を1行出します。メンバーの起動は待ちません。
- **レプリカ:** `--peers` に3つ書くと、3レプリカの Raft グループになります。アカウントを作るのは `--hosts` を渡した1つで、ほかのレプリカは `waiting for the topology from the other control plane replicas …` を出して構成を待ちます（最大 10 分）。レプリカが2つ以上で `--listen` がループバック以外なら、全レプリカに同じ `KOTOY_TOKEN` が必要です。手順は[コントロールプレーンを3つのサイトに置く](../guides/control-plane.md)にあります。
- **開き直し:** `DIRECTORY/control.json` があれば、その設定（グループ ID、番号、サイト、全レプリカのアドレス）と Raft のログで開き直します。構成のオプションは渡せません。渡せるのは `--listen` と、`control.json` と同じ値の `--peers`・`--id`・`--site` です。
- **フェイルオーバー:** コンソールの画面と `POST /api/failover` から、パーティションの書き込みリージョンを移せます。`--auto-failover` を付けると、書き込みリージョンが止まったときに自動でも移します。[フェイルオーバー](../architecture/multi-region.md#フェイルオーバー)
- **メンバーの追加:** `POST /api/members` に `host` を渡します。`topology.json` に記録してすぐ返り、そのホストの `kotoy node` が応答すると全グループに加えます。交換はできません（追加と削除を順に行います）。
- **メンバーの削除:** 全グループの構成から外して `topology.json` から消します。外された `kotoy node` は自分で終わり、データディレクトリーは残します。
- **調整:** コントロールプレーンのリーダーは 1 秒ごとに全グループの epoch と構成を確かめ、古い epoch のまま戻ってきたリージョン（停止していた旧書き込みリージョンなど）を複製先に切り替えます。各グループのメンバーが構成と違えば、構成に合わせます。
- **プロセスの操作:** できません（`/api/processes` は `available: false`）。

## kotoy node

1つのリージョンの1メンバーを動かします。全物理パーティションの Raft グループに、メンバー番号 `MEMBER` として参加します。

| 引数・オプション | 意味 |
| --- | --- |
| `ACCOUNT` | コントロールプレーンの URL（カンマで複数）か `topology.json` のパス |
| `DIRECTORY` | このメンバーのデータディレクトリー。メンバーごとに別にする。再起動では同じものを渡す |
| `REGION` | `regions` の1つ |
| `MEMBER` | そのリージョンのメンバー番号（`members` のキー） |
| `--bind HOST` | 待ち受けるインターフェース。既定は自分のアドレスのホスト。NAT の内側などでは `0.0.0.0` |

- **出力:** 全グループのメンバーを起動したら、標準出力に `{"ready":true,"region":"tokyo","member":1,"host":"10.0.0.1"}` を1行出します。ログは標準出力・標準エラーに続けて出ます。
- **待ち受け:** 構成に書かれた自分のアドレス（パーティションごとのポート）で待ち受けます。
- **複製:** 複製先のグループでは、リーダーのメンバーが書き込みリージョンの change feed を取り込みます。取り込む相手は、グループが知っている epoch の書き込みリージョンです。
- **リース:** 自動フェイルオーバーを有効にした multi region のアカウントでは、書き込みリージョンのグループのリーダーが、コントロールプレーンに `POST /api/lease` でリースを求め続けます。リースが切れている間は、書き込みを `no_lease` で拒否します。[書き込みのリース](../architecture/multi-region.md#書き込みのリース)
- **構成の変更:** 構成が変わると、新しい書き込みリージョンやメンバーに従います。`ACCOUNT` が URL なら、最後に受け取った構成を `DIRECTORY/topology.json` に書き、コントロールプレーンが答えないときはそれで起動します。
- **外されたとき:** 構成から自分が消えると、`{"removed":true,…}` を出して終わります。データディレクトリーは残します。
- **終了:** SIGTERM・SIGINT で、取り込みを止めてからグループを閉じます。SIGKILL で止めても、確定済みの書き込みは失われません。
- **ディレクトリーの中身:** `p<番号>/kotoy-raft-v3`（グループ ID・メンバー番号・アドレス。開くときに設定と照合する）、`p<番号>/log/`（Raft ログ）、`p<番号>/replica…`（RocksDB）。[ストレージ](../architecture/storage.md#メンバーのディレクトリー)

## kotoy start

`DIRECTORY` のアカウントを、このマシンだけで起動します。全メンバーを `kotoy node` の子プロセスとして起動し、同じプロセスで Web コンソールとコントロールプレーン（1レプリカ）を動かします。試す・開発する・テストするためのもので、使い方は[1台のマシンで動かす](../guides/single-host.md)にあります。

```mermaid
flowchart LR
    S["kotoy start ./data"] --> N1["kotoy node … tokyo 1"]
    S --> N2["kotoy node … tokyo 2"]
    S --> N3["kotoy node … osaka 1 …"]
    S --- C["Web コンソール・HTTP API<br/>--listen"]
    S --- P["コントロールプレーン"]
    P -- "記録" --> L[("control/<br/>Raft のログ")]
    P -- "書き出し" --> T[("topology.json")]
    B["ブラウザー"] -- HTTP --> C
```

| オプション | 既定値 | 意味 |
| --- | --- | --- |
| `--regions A,B,...` | `local` | リージョン名 |
| `--members 1\|3` | `1` | Raft グループごとのメンバー数 |

`--write-regions`（既定は `--regions` の先頭）、`--partitions`、`--consistency`、`--auto-failover`、`--indexes`、`--rtt`、`--listen` は [kotoy control](#kotoy-control) と同じです。`--hosts`・`--peers`・`--id`・`--site` は使えません。

- **新しいアカウント:** `DIRECTORY` にアカウントがなければ、上のオプション（`--listen` 以外）から作ります。`DIRECTORY/topology.json` だけがあれば、その構成で作ります。メンバーのアドレスは `127.0.0.1` の空いているポート、コンテナーは `orders`（パーティションキー `/customerId`）です。ほかの設定を使うには、先に [topology.json](topology.md) を書いておきます。
- **開き直し:** `DIRECTORY/control.json` があれば、`DIRECTORY/control/` の Raft のログから構成を戻して開きます。構成のオプションを渡すとエラーになるので、`kotoy start ./data` のように `DIRECTORY` だけ（と `--listen`）で実行します。止めている間に `topology.json` の設定を書き換えていれば、その変更を記録します（[作成後に変えられるもの](topology.md#作成後に変えられるもの)）。メンバーのアドレスがこのマシンのものでなければ起動しません（`kotoy control` を使います）。
- **出力:** 全メンバーが `ready` を出し、全グループにリーダーが立つと、`{"ready":true,"console":"http://127.0.0.1:52981/","directory":"/home/me/data","token":null,"replica":1,"site":"control"}` を1行出します。`token` は、トークンを求めるときにその置き場所（`KOTOY_TOKEN` かファイルのパス）です。`replica` と `site` は、コントロールプレーンのレプリカの番号とサイトです。
- **ログ:** メンバーの出力は `DIRECTORY/logs/<リージョン>-n<メンバー>.log` に追記します。
- **メンバーの操作:** コンソールの画面と `POST /api/processes` から、メンバーを停止（SIGKILL）・起動・一時停止（SIGSTOP）・再開（SIGCONT）できます。
- **メンバーの追加・削除:** コンソールの画面と `POST /api/members` から、リージョンにメンバーを追加・削除・交換できます。追加は新しいプロセスを起動して全パーティションの Raft グループに加え、削除はグループから外したあとプロセスを止めてデータディレクトリーを消します。
- **フェイルオーバーと調整:** `kotoy control` と同じです。
- **終了:** SIGINT（Ctrl+C）・SIGTERM で、コンソールを閉じ、全メンバーに SIGTERM を送って終わるのを待ちます（一時停止中のメンバーには先に SIGCONT を送ります）。`kotoy start` が SIGKILL で止まっても、メンバーはそれを検知して終わります。

## トークン

コンソールと HTTP API は、次のどちらかのときにトークンを求めます。`Authorization: Bearer <トークン>` のない API の呼び出しは 401 です。

- 環境変数 `KOTOY_TOKEN` があるとき。その値がトークンです。
- `--listen` がループバック以外のとき。`KOTOY_TOKEN` がなければ、`DIRECTORY/token` を使います。なければ作ります（ランダムな 32 バイト、所有者だけが読み書きできる）。

コントロールプレーンのレプリカが2つ以上で、ループバック以外で待ち受けるときは、`KOTOY_TOKEN` が必須です（各レプリカが別々の `DIRECTORY/token` を作ると、メンバーとドライバーがほかのレプリカに話しかけられないため）。

トークンを求めないのは、ループバックで待ち受けて `KOTOY_TOKEN` もないときだけです。このときは、`Host` と `Origin` が `127.0.0.1:PORT` か `localhost:PORT` 以外の要求を 403 で拒否します。トークンを求めるときは、`Origin` が `Host` と違う要求を 403 で拒否します。

## kotoy driver

1つのリージョンのクライアントセッションを、標準入出力の JSON Lines で提供します。Python の `Client` はこれを子プロセスとして起動します。

| 引数 | 意味 |
| --- | --- |
| `ACCOUNT` | コントロールプレーンの URL（カンマで複数）か `topology.json` のパス |
| `REGION` | このセッションのリージョン。読み取りはこのリージョンで行う |
| `MEMBER` | 最初に問い合わせるメンバー（既定はそのリージョンの最初のメンバー）。Session の読み取りを始めるメンバーと、Consistent prefix で読むメンバーになる |

- **出力:** 起動すると `{"ready":true}` を1行出します。そのあと、入力1行ごとに `{"result": …}` か `{"error": "…"}` を1行返します。[ドライバーのプロトコル](protocol.md)
- **終了:** 標準入力が閉じると終わります。
- **セッション:** セッショントークンはプロセスごとに持ちます。プロセスを起動し直すと空になります。
- **書き込みリージョンの移動:** 構成の変化に従って、書き込みの送り先を変えます。書き込みリージョンが答えない・`not_write_region`・`fenced`・`no_lease` のときは、構成を読み直しながら最大 30 秒再試行します。
- **起動時の構成:** `ACCOUNT` が URL なら、起動時にコントロールプレーンから構成を読みます。コントロールプレーンが答えないと起動できません。

## kotoy console

コントロールプレーンを持たない [Web コンソール](../guides/console.md)を、`--listen` のアドレス（既定は `127.0.0.1:0`）で提供します。`kotoy start` と `kotoy control` は同じコンソールを自分で提供するので、ふだんは不要です。

- **出力:** 待ち受けを始めると `{"ready":true,"url":"http://127.0.0.1:8080/"}` を1行出します。
- **待ち受け:** ループバック以外で待ち受けるには `KOTOY_TOKEN` が要ります。[トークン](#トークン)
- **メンバーの操作:** `kotoy console` はメンバーのプロセスもコントロールプレーンも持たないので、画面からの停止・起動、フェイルオーバー、メンバーの変更はできません（`/api/processes` は `available: false`）。

## HTTP API

`kotoy start`、`kotoy control`、`kotoy console` で共通です。

| HTTP API | 内容 |
| --- | --- |
| `GET /api/topology?after=&wait_ms=` | 構成（[topology.json](topology.md) と同じ形）。`after` に `version` を渡すと、それと違う版になるまで最大 `wait_ms`（30000 まで）待ってから返す（long poll）。メンバーとドライバーが URL から構成を読むのに使う |
| `GET /api/account` | リージョン、パーティション数、リージョンごとのメンバー番号とホスト、パーティションごとの書き込みリージョンと epoch、コンテナー（パーティションキーとインデックス）、整合性レベル、RTT、自動フェイルオーバーの時間、操作の可否（`control`・`launcher`）、コントロールプレーンのレプリカ（`replicas`: 番号、サイト、URL、リーダーか、このレプリカか） |
| `GET /api/status` | 全パーティション × 全リージョン × 全メンバーの LSN、global、ack、モード（`writer`・`replica`）、epoch、`fenced`、取り消した書き込みの数、Raft のロール・term・commit・スナップショット位置・ログの先頭・メンバー。1秒で答えないメンバーは `{"error":"unreachable"}` |
| `GET /api/feed?partition=&region=&limit=` | 1メンバーが持つ change feed の直近 `limit` 件（最大 50）。既定は `partition=0`、最初のリージョン、`limit=20` |
| `POST /api/execute` | `{"region": …, "op": …}` をそのリージョンのドライバーで実行する。`op` は書き込み・読み取り・クエリ・`session`・`clear_session`。`"trace": true` を付けると、ドライバーの各段階（行き先、答えたメンバー、時刻）を `trace` として返す。応答は `{"region", "partition", "result", "elapsedMs", "trace"}`。`region` と `trace` 以外の項目は[ドライバーのプロトコル](protocol.md)の要求と同じ |
| `GET /api/trace?partition=&lsn=` | 全リージョン × 全メンバーについて、その LSN を適用した時刻（`appliedAt`）と global LSN が届いた時刻（`globalAt`）。時刻はエポックからのミリ秒。古くて記録が残っていなければ `null` |
| `GET /api/processes`・`POST /api/processes` | メンバーのプロセスの状態と操作（`{"region", "member", "action": "stop" \| "start" \| "pause" \| "resume"}`）。`kotoy start` だけ |
| `POST /api/members` | `{"region", "action": "add", "host"}`・`{"region", "action": "remove" \| "replace", "member"}`。`host` は `kotoy control` の追加で使う（`10.0.0.4` か `10.0.0.4:7100`）。追加・交換で増えたメンバー番号（`added`）、そのホスト（`host`）、まだ加わっていないか（`pending`）、新しいメンバーの一覧（`members`）を返す。交換は `kotoy start` だけ。`kotoy console` ではできない |
| `POST /api/failover` | `{"partition", "region", "force": false}`。書き込みリージョンを `region` へ移し、`{"partition", "from", "to", "epoch", "start", "startedAt", "force", "reason", "undone", "pending"}` を返す（`pending: true` のときは `start`・`startedAt`・`undone` がない）。`force` なしは計画フェイルオーバー。決定を記録した後で移動先が答えなければ、`pending: true` を返し、移動先が答えたときに epoch を始める。`kotoy console` ではできない |
| `GET /api/events` | コントロールプレーンの出来事（`failover`、`failover_failed`、`resumed`、`unfenced`、`rejoined`、`member_pending`、`member_added`、`member_removed`）の直近 200 件。Raft のログで複製するので、再起動しても残る |
| `POST /api/lease` | `{"partition", "region", "epoch"}`。書き込みリージョンのメンバーがリースを求める。`{"granted", "ms", "writer", "epoch"}` を返す。構成がそのリージョンとその epoch を書き込みリージョンとしていて、自動フェイルオーバーが有効な multi region のアカウントのときだけ `granted` |
| `POST /api/snapshot` | 全グループの全メンバーに、いまスナップショットを作らせる。メンバーごとのスナップショット位置を返す |
| `GET /api/lost?partition=&region=` | 強制フェイルオーバーでそのリージョンが取り消した書き込み（LSN、書き込んだ epoch、取り消した epoch、アイテム）。取り消したフェイルオーバーの順、その中は LSN 順。最大 10,000 件 |

POST は `Content-Type: application/json` だけを受け付け（それ以外は 415）、本文は 512 KiB までです。トークンを求めるときは、すべての API に `Authorization: Bearer <トークン>` が要ります（[トークン](#トークン)）。

```sh
curl -s -H "Authorization: Bearer $KOTOY_TOKEN" -H 'Content-Type: application/json' http://ctl:8080/api/execute \
  -d '{"region": "osaka", "op": "upsert", "container": "orders", "doc": {"id": "o1", "customerId": "c1", "total": 30}}'
```

失敗すると、本文は `{"error": "理由"}` です。

| status | 起きるとき |
| --- | --- |
| 400 | 要求が不正（未知のリージョン・コンテナー・操作、JSON の誤りなど） |
| 401 | トークンがないか、違う |
| 403 | `Host` か `Origin` ヘッダーが、コンソールのアドレスと合わない |
| 404 | ない API |
| 413 | 本文が 512 KiB を超えた |
| 415 | `Content-Type` が `application/json` でない |
| 503 | リーダーのないグループ、時間内に答えなかったリージョン、リーダーでないレプリカへの変更（`leader` を添える） |
| 500 | そのほかの失敗 |

- **リーダーだけの API:** `POST /api/failover`、`POST /api/members`、`POST /api/lease` は、コントロールプレーンのリーダーだけが受け付けます。ほかのレプリカは 503 と `{"error", "leader"}`（リーダーの URL。分からなければ `null`）を返します。リースは、リーダーが過半数のレプリカから直近 750 ms 以内に応答を受けていないときも 503 です。
- **どのレプリカでも答える API:** `GET /api/topology`、`/api/account`、`/api/status`、`/api/events` などの読み取りは、各レプリカが自分の適用した構成で答えます。

## ネットワーク分断の注入

テストのために、サイトの間の通信を止められます。全プロセスの環境変数 `KOTOY_FAULTS` に同じファイルのパスを入れておき、そのファイルに止める組を書きます。

```json
{"cut": [["tokyo", "osaka"], ["tokyo", "witness"]]}
```

- **サイト:** メンバーとドライバーはリージョン名、コントロールプレーンのレプリカは `--site`、`kotoy start` のコンソールは `control`、`kotoy console` は `console` です。
- **止まる通信:** 組の両端の間の、Raft グループへの呼び出し（メンバーの複製、ドライバーの読み書き、コントロールプレーンの操作と状態の確認）、構成とリースの HTTP、コントロールプレーンのレプリカ同士の Raft です。呼び出す側が送る前に失敗させます。レプリカ同士の Raft だけは、受け側で捨てます。
- **反映:** 各プロセスは、ファイルを 50 ms に 1 回まで読み直します。ファイルは一時ファイルに書いてから置き換えます。
- **使わないとき:** `KOTOY_FAULTS` がなければ、何も止めません。

`python/test_partition.py` が、これで書き込みリージョンを切り離します。
