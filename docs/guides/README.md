# 構成を選んで起動する

kotoy-db は `kotoy start` で起動します。データディレクトリーを1つ渡すと、全メンバーのプロセスと Web コンソールを1台のマシンで起動し、Ctrl+C で全部を止めます。アプリは Python の `Client` などで接続します。メンバーを複数のホストに置くときは、[複数のホストで動かす](multi-host.md)の手順を使います。

## 準備

JDK 25 と Python 3.9 以降を用意し、リポジトリーのルートで `kotoy` コマンドを作ります。

```sh
./gradlew :server:installDist        # server/build/install/kotoy/bin/kotoy ができる
export PATH="$PWD/server/build/install/kotoy/bin:$PATH"
```

Python のコードは `PYTHONPATH=python` を付けて実行します。`kotoydb` は標準ライブラリーだけを使います。

## 構成を選ぶ

| やりたいこと | 構成 | 起動コマンド |
| --- | --- | --- |
| 手元のアプリから保存・検索する | standalone（1 × 1） | `kotoy start ./data` |
| 3台の複製とリーダー交代を試す | single region（1 × 3） | `kotoy start ./single --members 3` |
| リージョン間の複製と整合性レベルを比べる | multi region（N × 3） | `kotoy start ./multi --regions tokyo,osaka --members 3 --rtt tokyo/osaka=10` |
| パーティションごとに書き込むリージョンを分ける | multi region（N × 3） | `kotoy start ./geo --regions tokyo,osaka --write-regions tokyo,osaka --members 3 --rtt tokyo/osaka=10` |
| メンバーを別々のホストに置く | どれでも | `kotoy control ./account --hosts tokyo=10.0.0.1,tokyo=10.0.0.2,tokyo=10.0.0.3 --listen 0.0.0.0:8080` と、各ホストの `kotoy node`（[複数のホストで動かす](multi-host.md)） |

どの構成も、API・SQL・コンソールは同じです。違いは[基本の概念](../concepts.md#3つの構成)にあります。オプションの一覧は [kotoy start](../reference/cli.md#kotoy-start) にあります。

```console
$ kotoy start ./multi --regions tokyo,osaka --members 3 --partitions 2 --rtt tokyo/osaka=10
starting tokyo x3, osaka x3 with 2 partition(s) in /home/me/multi
{"ready":true,"console":"http://127.0.0.1:52981/","directory":"/home/me/multi"}
```

- **起動の完了:** 全メンバーが起動し、全グループにリーダーが立つと `{"ready":true,…}` を出します。`console` の URL をブラウザーで開くと [Web コンソール](console.md)が出ます。
- **2回目以降:** 同じディレクトリーを渡すと、`topology.json` の設定のままデータを開き直します。書き込みリージョンとメンバーは、止めずに変えられます（[動かしたまま構成を変える](operations.md)）。リージョンやパーティションの数を変えるには、新しいディレクトリーで作り直します。
- **止める:** Ctrl+C（SIGTERM）で全メンバーを止めます。`kotoy start` が強制終了されても、メンバーは後を追って終わります。

## 接続する

`kotoy start` が書いた `topology.json` とリージョンを `Client` に渡します。

```python
from kotoydb import Client

with Client("./multi/topology.json", "osaka") as client:
    orders = client.container("orders")          # パーティションキーは /customerId
    orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})       # tokyo で確定する
    print(orders.query_items("SELECT VALUE c.total FROM c WHERE c.customerId = 'c1'"))   # Session: [30]
```

- **書き込み:** どのリージョンのクライアントからでも書けます。アイテムが入る物理パーティションの書き込みリージョンで確定し、change feed で他のリージョンへ複製されます。既定では全パーティションの書き込みリージョンが最初のリージョン（この例では tokyo）です。
- **書き込みリージョンを分ける:** `--write-regions tokyo,osaka` は p0 を tokyo、p1 を osaka に割り当てます（足りなければ先頭から繰り返す）。osaka のクライアントが p1 に入るアイテムを書くと、リージョン間の往復なしに osaka で確定します。どのアイテムがどのパーティションに入るかはパーティションキーのハッシュで決まります。
- **読み取り:** クライアントのリージョンで読みます。`consistency="eventual"` などで、そのリージョンのメンバーから弱いレベルで読めます。[Python から読み書きする](python.md)
- **`--rtt`:** リージョン間の呼び出しの前後に加える擬似的な往復遅延です。`kotoy start` では、すべてのプロセスが同じマシンのループバックで動くので、これでリージョン間の距離を再現します。

メンバーが止まったときの振る舞いは、構成によって次のように違います。

| 構成 | メンバーが止まったとき |
| --- | --- |
| standalone | 1台のログと RocksDB に同期書き込みしてから応答する。メンバーが止まっている間は読み書きできない |
| single region | 残り2台で読み書きを続ける。止めたのがリーダーなら、新しいリーダーが決まるまでの数秒間、書き込みは失敗し得る。[エラーと再送](python.md#エラーと再送) |
| multi region | パーティションごとに、その書き込みリージョンの過半数が動いていれば書き込める。書き込みリージョンが丸ごと止まったら、[フェイルオーバー](operations.md#書き込みリージョンを移す)で別のリージョンへ移す（`--auto-failover` なら自動）。他のリージョンが止まると、Strong と Bounded staleness の書き込みは待たされ、戻らなければ時間切れや `throttled` になる |

## コードから起動する（LocalAccount）

テストや実験のスクリプトでは、`LocalAccount` で起動から停止までをコードに書けます。`LocalAccount` は `topology.json` を書き出して `kotoy start` を実行し、全グループにリーダーが立つまで待ちます。`with` を抜けると止めます。

```python
from kotoydb import LocalAccount

rtt = {"tokyo/osaka": 10, "tokyo/virginia": 150, "osaka/virginia": 160}
with LocalAccount("./multi", regions=("tokyo", "osaka", "virginia"), partitions=2, rtt_ms=rtt) as account:
    with account.client("virginia") as client:
        orders = client.container("orders")
        orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
        account.stop_node("osaka", 1)                # 強制終了しても、残り2台で続ける
        print(orders.read_item("o1", "c1"))
    print(account.console())                         # Web コンソールの URL
```

3リージョン・2パーティションなら、9プロセスが6つの Raft グループ（各3メンバー）を作ります。`kotoy start` のオプションにない設定（コンテナー、Bounded staleness の上限、待ち時間）も指定できます。

## LocalAccount の引数

| 引数 | 既定値 | 意味 |
| --- | --- | --- |
| `directory` | 必須 | データディレクトリー。なければ作る |
| `regions` | `("tokyo", "osaka")` | リージョン名の並び |
| `write_region` | `regions` の先頭 | 全パーティションの書き込みリージョン |
| `write_regions` | なし | パーティションごとの書き込みリージョン。p0, p1, … に順に割り当てる。`write_region` より優先する |
| `partitions` | `2` | 物理パーティションの数 |
| `members` | `3` | 作成時のグループごとのメンバー数。`1` か `3`。あとから `add_member` などで変えられる |
| `consistency` | `"session"` | アカウントの整合性レベル |
| `containers` | `{"orders": "/customerId"}` | コンテナー名とパーティションキーのパス。インデックスも作るときは `{"orders": {"partitionKey": "/customerId", "indexes": ["/status"]}}` |
| `rtt_ms` | なし | リージョン間の擬似 RTT。`{"tokyo/osaka": 10}` の形 |
| `bounded_staleness` | `(100, 5.0)` | Bounded staleness の上限（版の数 K、秒数 T） |
| `throttle_timeout_ms` | `10000` | Bounded で拒否された書き込みを、ドライバーが再試行し続ける時間 |
| `strong_timeout_ms` | `10000` | Strong の書き込み・読み取りが、全リージョンへの到達を待つ時間 |
| `auto_failover` | なし | 書き込みリージョンのグループにリーダーがない状態がこの秒数続くと、自動フェイルオーバーする |
| `feed_retention` | `1000` | change feed に残す件数 |
| `snapshot_entries` | `10000` | スナップショットを作る間隔（Raft ログの件数） |
| `console_port` | `0` | Web コンソールのポート（`127.0.0.1`）。`0` は空いているポート |
| `token` | なし | コンソールの API に求めるトークン。省くと環境変数 `KOTOY_TOKEN`。どちらもなければ求めない |
| `executable` | 下記 | `kotoy` コマンドの場所 |
| `faults` | `False` | `True` なら全プロセスが `directory/faults.json` を見て、`isolate(region)` と `heal()` でリージョンを切り離せる（[ネットワーク分断の注入](../reference/cli.md#ネットワーク分断の注入)） |

- **`kotoy` の場所:** `executable`、環境変数 `KOTOY_BIN`、`PATH` 上の `kotoy`、`server/build/install/kotoy/bin/kotoy` の順に探します。
- **開き直し:** `directory` に `topology.json` があれば、その設定で開きます。このとき `regions` や `members` などの引数は使いません。書き込みリージョンとメンバーは、止めずに変えられます（`failover`、`add_member` など）。リージョンやパーティションの数を変えるには、新しいディレクトリーで作り直します。

## データディレクトリー

`kotoy start` と `LocalAccount` は、同じ形のディレクトリーを使います。

```text
./multi/topology.json            アカウントの設定。CLI や Client にそのまま渡せる
./multi/logs/tokyo-n1.log        メンバーのプロセスごとのログ
./multi/logs/start.log           kotoy start の出力（LocalAccount が起動したとき）
./multi/tokyo/n1/p0/             メンバーのデータ。物理パーティションごとに Raft ログと RocksDB
```

中身の詳細は[ストレージ](../architecture/storage.md#メンバーのディレクトリー)にあります。

## メンバーを止めて試す

`kotoy start` は、起動したメンバーのプロセスを止めたり凍結したりできます。障害を起こして振る舞いを確かめるための操作で、画面からは [Web コンソール](console.md)の概要ページ、コードからは `LocalAccount` のメソッドで行います。メンバーの追加・削除とフェイルオーバーは[動かしたまま構成を変える](operations.md)にあります。

| 操作 | `LocalAccount` のメソッド | 起きること |
| --- | --- | --- |
| 停止 | `stop_node(region, member)` | プロセスを強制終了する（クラッシュ相当）。データは残る |
| 起動 | `start_node(region, member)` | 止めたメンバーを起動し直す。続きのログから再開する |
| 一時停止 | `pause_node(region, member)` | SIGSTOP で凍結する。ソケットは開いたまま何も応答しない。長い GC 停止や通信断に近い |
| 再開 | `resume_node(region, member)` | SIGCONT で再開する |
| 状態 | `node_states()` | `{"tokyo/1": "running", "osaka/2": "paused", ...}` |

`LocalAccount` には、ほかに次のメソッドがあります。全メソッドは [Python API](../reference/python.md#localaccount) にあります。

| メソッド | 内容 |
| --- | --- |
| `client(region, **options)` | そのリージョンの[クライアント](python.md)を返す |
| `console()` | Web コンソールの URL を返す |
| `topology(name, **changes)` | 設定を変えた `topology.json` を別名で書き出し、そのパスを返す |

## うまくいかないとき

| 状況 | 原因と対処 |
| --- | --- |
| 書き込みの応答が返らなかった、結果が分からない | 同じ `request_id` で再送します。初回の結果が返り、二重には書き込まれません。[エラーと再送](python.md#エラーと再送) |
| リーダーを止めた直後に書き込みが失敗した | 残りのメンバーが新しいリーダーを選ぶまで（数秒）失敗し得ます。同じ `request_id` で再送します。standalone では、メンバーを起動し直すまで読み書きできません |
| 書き込みが `throttled` や時間切れになる | Bounded staleness か Strong で、遅れているリージョンがあります。`client.status()` か[コンソール](console.md)で確認します |
| 書き込みリージョンを丸ごと止めたら、そのパーティションへの書き込みが約 30 秒後に失敗した | ドライバーは書き込みリージョンが変わるのを待って、最大 30 秒再試行します。その間に[書き込みリージョンを移す](operations.md#書き込みリージョンを移す)か、`--auto-failover` を付けて起動しておきます |
| 一時停止したメンバーがいると、最初の読み取りが約2秒かかる | ドライバーが応答しないメンバーを待ってから次を試すためです。数秒間はそのメンバーを後回しにするので、続く読み取りは遅くなりません |
| `did not start` で起動に失敗する | `logs/<リージョン>-n<メンバー>.log` を確認します。ポートの衝突や、別の構成で作ったディレクトリーを開いていることがあります |
