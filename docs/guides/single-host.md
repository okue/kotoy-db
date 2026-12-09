# 1台のマシンで動かす

試す、アプリを開発する、テストや実験を書く、といった用途では、アカウント全体を1台のマシンで動かします。`kotoy start` は、このマシンでコントロールプレーン（1レプリカ）と Web コンソールを動かし、全メンバーを `kotoy node` の子プロセスとして起動します。Ctrl+C で全部を止めます。複数のホストに置くときとの違いは次のとおりです。

| | 複数のホスト（`kotoy control`） | 1台のマシン（`kotoy start`） |
| --- | --- | --- |
| メンバーの起動 | 各ホストで `kotoy node` を起動する | `kotoy start` が子プロセスとして起動する |
| メンバーのアドレス | `--hosts` で指定する | `127.0.0.1` の空いているポート |
| リージョン間の遅延 | 実際のネットワークの遅延 | `--rtt` で加える擬似 RTT |
| メンバーの追加・削除 | 追加は記録だけで、そのホストで `kotoy node` を起動する。外したメンバーのデータは残る | プロセスの起動・停止まで行う。外したメンバーのデータは消す。交換もできる |
| メンバーを止める・凍結する | できない（各ホストのプロセスは管理しない） | コンソールと `LocalAccount` からできる |
| アプリからの接続 | コントロールプレーンの URL | `topology.json` のパスか、コンソールの URL |
| コントロールプレーンのレプリカ | 1つか3つ | 1つ |

それ以外（API・SQL・整合性レベル・フェイルオーバー）は同じです。

## 準備

JDK 25 と Python 3.9 以降を用意し、リポジトリーのルートで `kotoy` コマンドを作ります。

```sh
./gradlew :server:installDist        # server/build/install/kotoy/bin/kotoy ができる
export PATH="$PWD/server/build/install/kotoy/bin:$PATH"
```

Python のコードは `PYTHONPATH=python` を付けて実行します。`kotoydb` は標準ライブラリーだけを使います。

## 構成を選んで起動する

| やりたいこと | 構成 | 起動コマンド |
| --- | --- | --- |
| 手元のアプリから保存・検索する | standalone（1 × 1） | `kotoy start ./data` |
| 3台の複製とリーダー交代を試す | single region（1 × 3） | `kotoy start ./single --members 3` |
| リージョン間の複製と整合性レベルを比べる | multi region（N × 3） | `kotoy start ./multi --regions tokyo,osaka --members 3 --rtt tokyo/osaka=10` |
| パーティションごとに書き込むリージョンを分ける | multi region（N × 3） | `kotoy start ./geo --regions tokyo,osaka --write-regions tokyo,osaka --members 3 --rtt tokyo/osaka=10` |

オプションの一覧は [kotoy start](../reference/cli.md#kotoy-start) にあります。

```console
$ kotoy start ./multi --regions tokyo,osaka --members 3 --partitions 2 --rtt tokyo/osaka=10
starting tokyo x3, osaka x3 with 2 partition(s) in /home/me/multi
{"ready":true,"console":"http://127.0.0.1:52981/","directory":"/home/me/multi","token":null,"replica":1,"site":"control"}
```

- **起動の完了:** 全メンバーが起動し、全グループにリーダーが立つと `{"ready":true,…}` を出します。`console` の URL をブラウザーで開くと [Web コンソール](console.md)が出ます。
- **`--rtt`:** リージョン間の呼び出しの前後に加える擬似的な往復遅延です。すべてのプロセスが同じマシンのループバックで動くので、これでリージョン間の距離を再現します。
- **2回目以降:** `kotoy start ./multi` のように同じディレクトリーだけを渡すと、`topology.json` の設定のままデータを開き直します。構成のオプション（`--regions` など）を付けるとエラーになります。書き込みリージョンとメンバーは、止めずに変えられます（[動かしたまま構成を変える](operations.md)）。リージョンやパーティションの数を変えるには、新しいディレクトリーで作り直します。
- **止める:** Ctrl+C（SIGINT）か SIGTERM で全メンバーを止めます。`kotoy start` が強制終了されても、メンバーは後を追って終わります。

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
- **書き込みリージョンを分ける:** `--write-regions tokyo,osaka` なら、osaka のクライアントが p1 に入るアイテムを書くと、リージョン間の往復なしに osaka で確定します。どのアイテムがどのパーティションに入るかは、パーティションキーのハッシュで決まります。
- **読み取り:** クライアントのリージョンで読みます。`consistency="eventual"` などで、そのリージョンのメンバーから弱いレベルで読めます。[Python から読み書きする](python.md)

## コードから起動する（LocalAccount）

テストや実験のスクリプトでは、`LocalAccount` で起動から停止までをコードに書けます。`LocalAccount` は `topology.json` を書き出して `kotoy start` を実行し、全グループにリーダーが立つまで待ちます。`with` を抜けると止めます。

```python
from kotoydb import LocalAccount

rtt = {"tokyo/osaka": 10, "tokyo/virginia": 150, "osaka/virginia": 160}
with LocalAccount("./three", regions=("tokyo", "osaka", "virginia"), partitions=2, rtt_ms=rtt) as account:
    with account.client("virginia") as client:
        orders = client.container("orders")
        orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
        account.stop_node("osaka", 1)                # 強制終了しても、残り2台で続ける
        print(orders.read_item("o1", "c1"))
    print(account.console())                         # Web コンソールの URL
```

3リージョン・2パーティションなら、9プロセスが6つの Raft グループ（各3メンバー）を作ります。`kotoy start` のオプションにない設定（コンテナー、Bounded staleness の上限、待ち時間）も指定できます。`LocalAccount` は `Account` のサブクラスなので、フェイルオーバーやメンバーの変更は、複数のホストのときと同じメソッドで行えます。

ディレクトリーにアカウントがあれば、引数を使わずにそのアカウントを開きます。上の例を `./multi`（`kotoy start` で作った2リージョンのアカウント）で動かすと、virginia がないので失敗します。構成の違うアカウントには、別のディレクトリーを使います。

### 自分のコンテナーで始める

CLI で作ると、コンテナーは `orders`（パーティションキー `/customerId`）だけです。コンテナーは作った後に足せないので、`LocalAccount` で作ります。一度作れば、その後は `kotoy start` でも開けます。

```python
from kotoydb import LocalAccount

with LocalAccount("./app", regions=("local",), members=1, partitions=1,
                  containers={"users": "/tenantId", "orders": {"partitionKey": "/customerId", "indexes": ["/status"]}}):
    pass                                         # 作るだけ。以後は kotoy start ./app で開ける
```

### テストで使う

起動には数秒から10秒ほどかかり、データをまとめて消す API はありません。テストの実行ごとにアカウントを1つ作って共有し、テストごとに別のパーティションキーを使うと、テストどうしが干渉しません。pytest なら次のように書けます。

```python
import pytest
from kotoydb import LocalAccount

@pytest.fixture(scope="session")
def account(tmp_path_factory):
    with LocalAccount(str(tmp_path_factory.mktemp("kotoy")), regions=("local",), members=1, partitions=1) as account:
        yield account

@pytest.fixture
def orders(account):
    with account.client("local") as client:
        yield client.container("orders")

def test_total(orders, request):
    customer = request.node.name                 # テストごとに別の論理パーティション
    orders.upsert_item({"id": "o1", "customerId": customer, "total": 30})
    assert orders.read_item("o1", customer)["total"] == 30
```

`Client` は1つにつきドライバーの JVM を1つ起動するので、テストごとに開くと遅くなります。多くのテストがあるなら、`client` もセッション単位の fixture にします。

## LocalAccount の引数

既定値は、CLI（standalone の `local` × 1メンバー × 1パーティション）と違い、tokyo・osaka × 3メンバー × 2パーティションです。

| 引数 | 既定値 | 意味 |
| --- | --- | --- |
| `directory` | 必須 | データディレクトリー。なければ作る。アカウントがあれば、ほかの引数を使わずにそれを開く |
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
| `auto_failover` | なし | コントロールプレーンから書き込みリージョンのリーダーが見えない状態（停止や分断）がこの秒数続くと、自動フェイルオーバーする |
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
./multi/control.json             コントロールプレーンのレプリカの設定（グループ ID、番号、サイト）
./multi/control/                 コントロールプレーンの Raft のログ。構成の正本
./multi/token                    コンソールの API のトークン（ループバック以外で待ち受けたときなど）
./multi/logs/tokyo-n1.log        メンバーのプロセスごとのログ
./multi/logs/start.log           kotoy start の出力（LocalAccount が起動したとき）
./multi/tokyo/n1/p0/             メンバーのデータ。物理パーティションごとに Raft ログと RocksDB
```

中身の詳細は[ストレージ](../architecture/storage.md#メンバーのディレクトリー)にあります。

## メンバーを止めて試す

`kotoy start` は、起動したメンバーのプロセスを止めたり凍結したりできます。障害を起こして振る舞いを確かめるための操作で、画面からは [Web コンソール](console.md)の概要ページ、コードからは `LocalAccount` のメソッドで行います。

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

ここでは、1台のマシンに特有の状況だけを挙げます。書き込みの失敗や再送など、置き方によらない状況は[ホストに置いて起動する](README.md#うまくいかないとき)にあります。

| 状況 | 原因と対処 |
| --- | --- |
| `did not start` で起動に失敗する | `logs/<リージョン>-n<メンバー>.log` を確認します。ポートの衝突や、別の構成で作ったディレクトリーを開いていることがあります |
| 一時停止したメンバーがいると、最初の読み取りが約2秒かかる | ドライバーが応答しないメンバーを待ってから次を試すためです。数秒間はそのメンバーを後回しにするので、続く読み取りは遅くなりません |
| `… is an existing control plane replica; only --listen applies` で起動しない | 作ったアカウントを、構成のオプション付きで開こうとしています。`kotoy start ./multi` のようにディレクトリーだけを渡します（`--listen` は付けられます） |
| `account did not start` と、`logs/start.log` に `The directory is already locked` | 同じディレクトリーで、別の `kotoy start` か `LocalAccount` が動いています。そちらを止めるか、別のディレクトリーを使います |
| `KotoyError: kotoy connection closed`（標準エラーに `Unknown region …`） | アカウントにないリージョンでクライアントを開きました。`topology.json` の `regions` を確かめます。既存のディレクトリーを開くと `regions` の引数は使われません |
| `open the client with a with statement` | `Client` を `with` の外で使いました。`with Client(…) as client:` で開きます |
| `kotoy` が見つからない | `server/build/install` をビルドするか、環境変数 `KOTOY_BIN` に `kotoy` のパスを設定します |
| バックグラウンドで起動した `kotoy start` が `kill -INT` で止まらない | シェルがバックグラウンド（`&` や `nohup`）で起動したプロセスは、SIGINT を無視することがあります。`kill <PID>`（SIGTERM）で止めます |
| `--hosts` を付けると `kotoy start runs every member on this machine` で失敗する | `kotoy start` は全メンバーをこのマシンで動かします。ほかのホストに置くときは `kotoy control` を使います（[ホストに置いて起動する](README.md)） |
