# 構成を選んで起動する

kotoy-db は、Python の `LocalAccount` で1台のホストに起動するのが基本の使い方です。`LocalAccount` は `topology.json` を書き出し、メンバーのプロセスを起動し、クライアントを渡します。手でプロセスを起動する方法は[プロセスを手で起動する](manual.md)にあります。

## 準備

JDK 25 と Python 3.9 以降を用意し、リポジトリのルートで `kotoy` コマンドを作ります。

```sh
./gradlew :server:installDist        # server/build/install/kotoy/bin/kotoy ができる
```

Python のコードは `PYTHONPATH=python` を付けて実行します。`kotoydb` は標準ライブラリだけを使います。

## 構成を選ぶ

| やりたいこと | 構成 | `LocalAccount` の引数 |
| --- | --- | --- |
| 手元のアプリから保存・検索する | standalone（1 × 1） | `regions=("local",), members=1, partitions=1` |
| 3台の複製とリーダー交代を試す | single region（1 × 3） | `regions=("tokyo",)` |
| リージョン間の複製と整合性レベルを比べる | multi region（N × 3） | `regions=("tokyo", "osaka", "virginia"), rtt_ms={...}` |

どの構成も、API・SQL・コンソールは同じです。違いは[基本の概念](../concepts.md#3つの構成)にあります。

### standalone

```python
from kotoydb import LocalAccount

with LocalAccount("./kotoy-data", regions=("local",), members=1, partitions=1) as account:
    with account.client("local") as client:
        orders = client.container("orders")          # パーティションキーは /customerId
        orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})
        print(orders.query_items("SELECT VALUE c.total FROM c WHERE c.customerId = 'c1'"))   # [30]
```

1台のメンバーのログと RocksDB に同期書き込みしてから応答します。メンバーが止まっている間は読み書きできません。

### single region

```python
with LocalAccount("./single", regions=("tokyo",), partitions=1, consistency="strong") as account:
    with account.client("tokyo") as client:
        orders = client.container("orders")
        orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
        account.stop_node("tokyo", 1)                # 強制終了しても、残り2台で読み書きを続ける
        print(orders.read_item("o1", "c1"))
```

止めたのがリーダーなら、残り2台が新しいリーダーを選ぶまでの数秒間、書き込みは失敗し得ます。[エラーと再送](python.md#エラーと再送)

### multi region

```python
rtt = {"tokyo/osaka": 10, "tokyo/virginia": 150, "osaka/virginia": 160}
with LocalAccount("./multi", regions=("tokyo", "osaka", "virginia"), partitions=2, rtt_ms=rtt) as account:
    with account.client("virginia") as client:
        orders = client.container("orders")
        item = orders.create_item({"id": "o1", "customerId": "c1", "total": 30})   # tokyo で確定する
        print(orders.read_item("o1", "c1"))                                        # Session: 自分の書き込みが読める
        print(orders.read_item("o1", "c1", consistency="eventual"))                # まだ届いていなければ None
```

最初のリージョン（tokyo）が書き込みリージョンです。virginia のクライアントの書き込みも tokyo で確定し、change feed で osaka と virginia へ複製されます。3リージョン・2パーティションなら、9プロセスが18の Raft グループを作ります。

`rtt_ms` は、リージョン間の呼び出しの前後に加える擬似的な往復遅延です。すべてのプロセスは同じホストのループバックで動きます。

## LocalAccount の引数

`LocalAccount(directory, **options)` は、`with` で入るとメンバーを起動し、全グループにリーダーが立つまで待ちます。抜けると全プロセスを止めます。

| 引数 | 既定値 | 意味 |
| --- | --- | --- |
| `directory` | 必須 | データディレクトリ。なければ作る |
| `regions` | `("tokyo", "osaka")` | リージョン名の並び |
| `write_region` | `regions` の先頭 | 書き込みリージョン |
| `partitions` | `2` | 物理パーティションの数 |
| `members` | `3` | グループごとのメンバー数。`1` か `3` |
| `consistency` | `"session"` | アカウントの整合性レベル |
| `containers` | `{"orders": "/customerId"}` | コンテナー名とパーティションキーのパス |
| `rtt_ms` | なし | リージョン間の擬似 RTT。`{"tokyo/osaka": 10}` の形 |
| `bounded_staleness` | `(100, 5.0)` | Bounded staleness の上限（版の数 K、秒数 T） |
| `throttle_timeout_ms` | `10000` | Bounded で拒否された書き込みを、ゲートウェイが再試行し続ける時間 |
| `strong_timeout_ms` | `10000` | Strong の書き込み・読み取りが、全リージョンへの到達を待つ時間 |
| `executable` | 下記 | `kotoy` コマンドの場所 |

- **`kotoy` の場所:** `executable`、環境変数 `KOTOY_BIN`、`PATH` 上の `kotoy`、`server/build/install/kotoy/bin/kotoy` の順に探します。
- **開き直し:** `directory` に `topology.json` があれば、その設定で開きます。このとき `regions` や `members` などの引数は使いません。構成を変えるには、新しいディレクトリで作り直します。

### データディレクトリ

```text
./multi/topology.json            アカウントの設定。CLI や Client にそのまま渡せる
./multi/logs/tokyo-n1.log        メンバーのプロセスごとのログ
./multi/logs/console.log         コンソールのログ
./multi/tokyo/n1/p0/             メンバーのデータ。物理パーティションごとに Raft ログと RocksDB
```

中身の詳細は[ストレージ](../architecture/storage.md#メンバーのディレクトリ)にあります。

## メンバーを止めて試す

`LocalAccount` は、起動したプロセスを操作できます。

| メソッド | 起きること |
| --- | --- |
| `stop_node(region, member)` | プロセスを強制終了する（クラッシュ相当）。データは残る |
| `start_node(region, member)` | 止めたメンバーを起動し直す。続きのログから再開する |
| `pause_node(region, member)` | SIGSTOP で凍結する。ソケットは開いたまま何も応答しない。長い GC 停止や通信断に近い |
| `resume_node(region, member)` | SIGCONT で再開する |
| `node_states()` | `{"tokyo/1": "running", "osaka/2": "paused", ...}` |
| `console(port=0)` | Web コンソールを起動して URL を返す。コンソールからも上の4つを操作できる |
| `client(region, member=1)` | そのリージョンの[クライアント](python.md)を返す |
| `topology(name, **changes)` | 設定を変えた `topology.json` を別名で書き出し、そのパスを返す |

状態をブラウザーで見ながら止めるには、[Web コンソール](console.md)の `examples/console.py` が便利です。

## うまくいかないとき

| 状況 | 確かめること |
| --- | --- |
| 書き込みの応答が返らなかった、結果が分からない | 同じ `request_id` で再送します。初回の結果が返り、二重には書き込まれません。[エラーと再送](python.md#エラーと再送) |
| リーダーを止めた直後に書き込みが失敗した | 残りのメンバーが新しいリーダーを選ぶまで（数秒）失敗し得ます。同じ `request_id` で再送します。standalone では、メンバーを起動し直すまで読み書きできません |
| 書き込みが `throttled` や時間切れになる | Bounded staleness か Strong で、遅れているリージョンがあります。`client.status()` か[コンソール](console.md)で確認します |
| 一時停止したメンバーがいると、最初の読み取りが約2秒かかる | ゲートウェイが応答しないメンバーを待ってから次を試すためです。数秒間はそのメンバーを後回しにするので、続く読み取りは遅くなりません |
| `node did not start` で起動に失敗する | `logs/<リージョン>-n<メンバー>.log` を確認します。ポートの衝突や、別の構成で作ったディレクトリを開いていることがあります |
