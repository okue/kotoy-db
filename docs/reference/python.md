# Python API

`python/kotoydb` は標準ライブラリーだけで動きます。`PYTHONPATH=python` で読み込みます。使い方は [Python から読み書きする](../guides/python.md)にあります。

```python
from kotoydb import Account, Client, KotoyError, LEVELS, LocalAccount, QueryPage, WriteRejectedError
```

## Client

`Client(topology, region, *, member=None, token=None, executable=None, environment=None)`

1つのリージョンの1セッション。`with` で入ると `kotoy driver` を子プロセスとして起動し、抜けると止めます。`with` の外で要求を送ると、`open the client with a with statement` の `KotoyError` になります。要求はロックで1件ずつ送ります。`topology` は `topology.json` のパスか、コントロールプレーンの URL（`http://ctl:8080/`）です。`token` はコントロールプレーンのトークンで、省くと環境変数 `KOTOY_TOKEN` を使います。`environment` は、ドライバーのプロセスに足す環境変数（`{"KOTOY_FAULTS": パス}` など）です。

| メンバー | 内容 |
| --- | --- |
| `container(name)` | `Container` を返す |
| `session_token` | セッショントークン `{"0": {"epoch": 0, "lsn": 42}, ...}`。代入すると、今のトークンと epoch・LSN それぞれの大きい方にそろえる |
| `clear_session()` | セッショントークンを空にする |
| `status()` | 物理パーティションごとに `{リージョン: 状態}` のリスト。[状態を確認する](../guides/python.md#状態を確認する) |
| `wait_ready(timeout=60)` | 全リージョンの全グループにリーダーが立つまで待つ |
| `region` | このセッションのリージョン |

`member` は、ドライバーが最初に問い合わせるメンバーです。省くとそのリージョンの最初のメンバーです。`executable` は `kotoy` コマンドの場所で、省くと環境変数 `KOTOY_BIN`、`PATH` 上の `kotoy`、`server/build/install/kotoy/bin/kotoy` の順に探します。

## Container

| メソッド | 戻り値 |
| --- | --- |
| `create_item(body, *, request_id=None)` | 書いたアイテム（`_lsn`・`_ts` 付き） |
| `upsert_item(body, *, if_match=None, request_id=None)` | 同上 |
| `replace_item(body, *, if_match=None, request_id=None)` | 同上 |
| `delete_item(item, partition_key, *, if_match=None, request_id=None)` | `None` |
| `read_item(item, partition_key, *, consistency=None)` | アイテムか `None` |
| `read_partition(partition_key, *, consistency=None)` | 論理パーティションの全アイテム（`id` 順） |
| `query_items(query, *, parameters=None, partition_key=None, consistency=None, max_item_count=None)` | 結果のリスト。`max_item_count` を渡すと、その件数ずつの要求で読んでつなぐ |
| `query_pages(query, *, max_item_count=None, continuation=None, parameters=None, partition_key=None, consistency=None)` | `QueryPage` を順に返すジェネレーター。`continuation` を渡すと、そのページの続きから |
| `batch(partition_key, *, request_id=None)` | `Batch` を渡すコンテキストマネージャー。抜けるときに確定する |

- **`item`:** アイテムの `id`。
- **`request_id`:** `uuid.UUID` か、UUID の形の文字列。省くと毎回新しく作ります。
- **`if_match`:** 読んだアイテムの `_lsn`。
- **`consistency`:** `LEVELS` の1つで、アカウントのレベル以下。
- **`parameters`:** `{"@min": 10}` か `[{"name": "@min", "value": 10}]`。
- **`QueryPage`:** 1ページの行のリスト（`list` のサブクラス）。`continuation` 属性に次のページのトークンを持ち、最後のページでは `None`。[結果をページに分けて受け取る](../guides/sql.md#結果をページに分けて受け取る)

書き込みが拒否されると `WriteRejectedError`、要求が失敗すると `KotoyError` が発生します。

## Batch

`with container.batch("c1") as b:` の中で操作を積み、抜けるときに1つの要求で送ります。例外で抜けたときは送りません。

| メンバー | 内容 |
| --- | --- |
| `create_item(body)` | 作成を積む |
| `upsert_item(body, *, if_match=None)` | upsert を積む |
| `replace_item(body, *, if_match=None)` | 置き換えを積む |
| `delete_item(item, *, if_match=None)` | 削除を積む。`item` はアイテムの `id` |
| `lsn` | 確定後、バッチの LSN |
| `items` | 確定後、操作ごとのアイテム（削除は `None`） |

## 例外と定数

| 名前 | 内容 |
| --- | --- |
| `KotoyError` | ドライバーが要求を受け付けなかった、時間切れ、セッションが閉じた |
| `WriteRejectedError(KotoyError)` | 書き込みが拒否された。`status`（`conflict`、`not_found`、`precondition_failed`、`throttled`）と `results`（操作ごとの判定）。書き込みリージョンの移動中に起きる `not_write_region`・`fenced`・`no_lease` は、ドライバーが 30 秒再試行するので通常は届かない |
| `LEVELS` | `("eventual", "prefix", "session", "bounded", "strong")`。弱い順 |

## Account

`Account(url, *, token=None, executable=None)`

コントロールプレーン（`kotoy control` か `kotoy start`）の URL で表されるアカウントです。プロセスは起動しません。`url` は1つの URL、URL のリスト、カンマで区切った文字列のどれかです。`token` を省くと環境変数 `KOTOY_TOKEN` を使います。[ホストに置いて起動する](../guides/README.md)

- **レプリカを渡り歩く:** 答えないレプリカは飛ばして次へ送ります。リーダーだけが受け付ける操作（フェイルオーバー、メンバーの変更）をほかのレプリカに送ると、返ってきたリーダーの URL へ送り直します。

| メンバー | 内容 |
| --- | --- |
| `client(region, **options)` | そのリージョンの `Client`。知っている全 URL とトークンを渡す |
| `console()` | いま話しかけているレプリカの URL |
| `urls()` | 知っている全 URL をカンマで並べた文字列（`kotoy node` と `kotoy driver` の `ACCOUNT` の形） |
| `replicas()` | コントロールプレーンのレプリカ。`{"id", "site", "url", "leader", "self"}` のリスト |
| `write_region(partition=0)`・`epoch(partition=0)`・`members_of(region)` | いまの書き込みリージョン、epoch、メンバー番号（`GET /api/topology` から読む）。`members_of` は、まだ加わっていないメンバーも含む |
| `failover(partition, region, force=False)` | 書き込みリージョンを移す。`{"partition", "from", "to", "epoch", "start", "startedAt", "force", "reason", "undone", "pending"}` を返す |
| `add_member(region, host=None)` | メンバーを追加して番号を返す。`kotoy control` では `host`（`"10.0.0.4"` か `"10.0.0.4:7100"`）が要り、記録だけしてすぐ返る。そのホストで `kotoy node` を起動すると加わる |
| `joined(region, member)` | そのメンバーが、リージョンの全グループの構成に入ったか |
| `remove_member(region, member)` | メンバーを外す。`kotoy start` はプロセスを止めてデータを消す。`kotoy control` では、外されたメンバーが自分で終わり、データを残す |
| `replace_member(region, member)` | 新しいメンバーを追加してから `member` を外す。新しい番号を返す。`kotoy start` だけ |
| `snapshot()`・`events()`・`lost_writes(partition, region)` | スナップショットを作る、コントロールプレーンの出来事、強制フェイルオーバーで取り消した書き込み |
| `token`・`binary` | トークン、`kotoy` の場所 |

失敗すると `KotoyError` を送出します。

## LocalAccount

`LocalAccount(directory, *, regions=("tokyo", "osaka"), write_region=None, write_regions=None, partitions=2, members=3, consistency="session", rtt_ms=None, containers=None, bounded_staleness=(100, 5.0), throttle_timeout_ms=10000, strong_timeout_ms=10000, auto_failover=None, feed_retention=1000, snapshot_entries=10000, console_port=0, token=None, executable=None, faults=False)`

`Account` のサブクラスです。`topology.json` を書き出し、`kotoy start` でアカウントを起動します。全メンバーはループバックで待ち受けます。`token` を渡すか `KOTOY_TOKEN` があると、コンソールの API はトークンを求めます。引数の意味は[1台のマシンで動かす](../guides/single-host.md#localaccount-の引数)にあります。`containers` の値は、パーティションキーのパス（`"/customerId"`）か、`{"partitionKey": "/customerId", "indexes": ["/status"]}` です。`auto_failover` は自動フェイルオーバーまでの秒数です。`faults=True` なら、メンバー・コンソール・クライアントのドライバーの全プロセスが `DIRECTORY/faults.json` を見るので（[ネットワーク分断の注入](cli.md#ネットワーク分断の注入)）、`isolate()` と `heal()` で通信を止められます。`with` で入ると `start()`、抜けると `stop()` を呼びます。

| メンバー | 内容 |
| --- | --- |
| `start(timeout=90)` | `kotoy start` を実行し、全グループにリーダーが立つまで待つ。出力は `logs/start.log` |
| `stop()` | `kotoy start` を止める。全メンバーも止まる |
| `client(region, **options)` | そのリージョンの `Client`。`topology.json` のパスを渡す。`options` は `member` など |
| `start_node(region, member)` | メンバーのプロセスを起動する。動いていれば何もしない。起動の完了は待たない。ログのパスを返す |
| `stop_node(region, member)` | 強制終了する |
| `pause_node(region, member)` | SIGSTOP で凍結する |
| `resume_node(region, member)` | SIGCONT で再開する |
| `node_states()` | `{"tokyo/1": "running" \| "paused" \| "stopped", ...}` |
| `isolate(region)` | そのリージョンと、ほかのリージョン・コンソール（コントロールプレーン、サイト名 `control`）の間の通信を止める。`faults=True` のときだけ |
| `heal()` | `isolate()` で止めた通信を戻す |
| `console()` | Web コンソールの URL を返す |
| `topology(name="topology.json", **changes)` | いまの設定を書き出してパスを返す。`changes` は [topology.json](topology.md) の項目名（`consistency`、`boundedStaleness`、`containers` など）と値で、その項目を上書きする |
| `write_region(partition=0)` | その物理パーティションのいまの書き込みリージョン（`topology.json` を直接読むので、止まっていても使える） |
| `epoch(partition=0)` | その物理パーティションのいまの epoch（フェイルオーバーの回数） |
| `members_of(region)` | そのリージョンのいまのメンバー番号のリスト |
| `failover(partition, region, force=False)` | 書き込みリージョンを移す。`force=False` は計画フェイルオーバー。`{"partition", "from", "to", "epoch", "start", "startedAt", "force", "reason", "undone", "pending"}` を返す |
| `add_member(region)` | メンバーを追加し、加わったら番号を返す（`host` は渡さない） |
| `remove_member(region, member)` | メンバーを外し、プロセスを止めてデータを消す |
| `replace_member(region, member)` | 新しいメンバーを追加してから `member` を外す。新しい番号を返す |
| `snapshot()` | 全メンバーにスナップショットを作らせる。メンバーごとのスナップショット位置のリストを返す |
| `events()` | コントロールプレーンの出来事（フェイルオーバー、復帰、メンバーの変更）。古い順 |
| `lost_writes(partition, region)` | 強制フェイルオーバーでそのリージョンが取り消した書き込み。取り消したフェイルオーバーの順、その中は LSN 順。最大 10,000 件 |
| `path`・`spec`・`regions`・`members`・`binary` | 設定ファイルのパス、作成時の設定、リージョン、作成時のメンバー数、`kotoy` の場所 |

`stop_node` などのメンバーの操作、フェイルオーバー、メンバーの変更は、`kotoy start` の HTTP API（`/api/processes`、`/api/failover`、`/api/members` など）を呼びます。失敗すると `KotoyError` を送出します（止まっているメンバーの一時停止など）。

## jepsen

`kotoydb.jepsen` は、障害を注入しながら履歴を記録し、整合性レベルの約束を検査します。[Jepsen 風に整合性を検査する](../guides/jepsen.md)

| 関数 | 内容 |
| --- | --- |
| `run(account, *, duration=20.0, nemesis="none", interval=3.0, clients_per_region=1, keys=4, seed=None, converge_timeout=60.0)` | 各リージョンのクライアントで読み書きし、障害を注入して、履歴を返す。`account` は物理パーティションが1つの `LocalAccount` で、作成時のメンバー（1〜3番）のまま使う。`nemesis` は `none`、`kill`、`pause`、`region`、`partition`、`mixed`。`partition` と `mixed` には `LocalAccount(faults=True)` が要る。`converge_timeout` は、障害を直した後に全リージョンがそろうまで待つ秒数 |
| `check(history, consistency, *, bound_versions=None)` | 履歴をレベルの約束で検査した結果。フェイルオーバーごとに取り消した確定済みの書き込み（`failovers`）も含む |
| `format_report(result)` | 検査結果の表 |
