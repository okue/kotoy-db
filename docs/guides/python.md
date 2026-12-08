# Python から読み書きする

`kotoydb.Client` は、1つのリージョンの1セッションです。`kotoy gateway` を子プロセスとして起動し、標準入出力の JSON Lines でやり取りします。メソッドの一覧は [Python API](../reference/python.md) にあります。

## クライアントを開く

```python
from kotoydb import Client, LocalAccount

with Client("./multi/topology.json", "osaka") as client:   # kotoy start で起動したアカウントに
    ...

with LocalAccount("./multi", regions=("tokyo", "osaka")) as account:
    with account.client("osaka") as client:          # コードから起動したアカウントに
        ...
```

- **リージョン:** どのリージョンのクライアントでも書き込めます。書き込みはアイテムが入る物理パーティションの書き込みリージョンへ送られ、読み取りは整合性レベルに応じて自リージョンか書き込みリージョンで行います。
- **スレッド:** 1つのクライアントは要求を1件ずつ処理します。並列に送るには、スレッドごとにクライアントを開きます。

## アイテムを書く・読む

```python
orders = client.container("orders")                  # パーティションキーは /customerId

item = orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
print(item["_lsn"], item["_ts"])                     # 書き込みの LSN と時刻（ミリ秒）

orders.upsert_item({"id": "o1", "customerId": "c1", "total": 35})
orders.replace_item({"id": "o1", "customerId": "c1", "total": 40})
print(orders.read_item("o1", "c1"))                  # なければ None
print(orders.read_partition("c1"))                   # 論理パーティション c1 の全アイテム（id 順）
orders.delete_item("o1", "c1")
```

| 操作 | 対象がないとき | 対象があるとき |
| --- | --- | --- |
| `create_item` | 作る | `conflict` |
| `upsert_item` | 作る | 置き換える |
| `replace_item` | `not_found` | 置き換える |
| `delete_item` | `not_found` | 消す |

- **アイテムの条件:** JSON オブジェクトで、文字列の `id` と、文字列のパーティションキーを持ちます。コンテナー名・パーティションキー・`id` をつないだキーは、UTF-16 で 64 KiB までです。
- **システムプロパティ:** 書き込みで付く `_lsn` と `_ts` は、送ったアイテムに含まれていても無視して付け直します。
- **id とパーティションキーは変えられない:** 別の値で置き換えると、別のアイテムとして扱われます。

SQL での検索は [SQL クエリ](sql.md)にあります。

## 同時更新を防ぐ

`if_match` に読んだ `_lsn` を渡すと、その後に別の書き込みがあったとき `precondition_failed` で拒否します（楽観的並行性制御。Cosmos DB の ETag と同じ使い方です）。

```python
from kotoydb import WriteRejectedError

item = orders.read_item("o1", "c1")
try:
    orders.replace_item({**item, "total": item["total"] - 10}, if_match=item["_lsn"])
except WriteRejectedError as e:
    if e.status != "precondition_failed":
        raise
    # 読んでから書くまでの間に、他の誰かが書いた。読み直して判断する
```

## まとめて確定する

同じパーティションキーの操作は、バッチで全部成功か全部失敗のどちらかにできます。

```python
with orders.batch("c1") as b:
    b.create_item({"id": "o2", "customerId": "c1", "total": 10})
    b.replace_item({"id": "o1", "customerId": "c1", "total": 20}, if_match=item["_lsn"])
    b.upsert_item({"id": "o3", "customerId": "c1", "total": 5})
print(b.lsn, b.items)                                # 1つの LSN。items は操作ごとの結果（削除なら None）
```

- **確定:** `with` を抜けるときに1つの要求で送ります。1つでも条件を満たさなければ何も書かず、`WriteRejectedError` の `results` に操作ごとの判定が入ります。
- **制限:** 全操作が同じパーティションキーを持ちます。文書の合計は 256 KiB までです。
- **判定は書き込み前の状態で行う:** 同じバッチで作ったアイテムを、同じバッチで置き換え・削除することはできません（`not_found` になります）。

仕組みは[取引の分離と確定](../architecture/transactions.md)にあります。

## 整合性レベルを選ぶ

アカウントのレベル（`LocalAccount(consistency=...)`）が、書き込みの待ち方を決めます。読み取りとクエリは `consistency=` で、それより弱いレベルを選べます。

```python
orders.read_item("o1", "c1", consistency="eventual")
orders.query_items("SELECT * FROM c", consistency="prefix")
```

| レベル | 書き込みが返るまで | 読み取りの読み先 | 保証 |
| --- | --- | --- | --- |
| `strong` | 全リージョンが適用するまで待つ | 自リージョンのリーダー経由。全リージョンに届いていない版なら、届くまで待つ | 線形化可能。どのリージョンでも古い値を読まない |
| `bounded` | 書き込みリージョンで確定したら返る。どこかのリージョンが K 版または T 秒遅れていれば拒否する | 自リージョンのリーダー経由 | 遅れは最大 K 版・T 秒 |
| `session` | 書き込みリージョンで確定したら返る | セッショントークンの LSN に追いついた自リージョンのメンバー | 自分の書き込みが読める。読み取りが巻き戻らない |
| `prefix` | 同上 | 自リージョンの決まったメンバー | 書き込み順の途中までの状態だけが見える |
| `eventual` | 同上 | 自リージョンのランダムなメンバー | いずれ全リージョンが同じ状態になる |

- **強いレベルは選べない:** アカウントより強いレベルを指定すると `Consistency strong is stronger than the account default session` のエラーになります。
- **遅延の目安:** tokyo（書き込み）と virginia の RTT が 150 ms のとき、tokyo からの Strong の書き込みは約 220 ms、それ以外のレベルは約 40 ms でした。[測定結果](../performance/multi-region.md)
- **保証の理由:** [リージョン間の複製と整合性](../architecture/multi-region.md#整合性レベルごとの保証)

### セッションを引き継ぐ

`session_token` は `{"物理パーティション番号": LSN}` です。別のクライアントに渡すと、そのクライアントでも自分の書き込みが読めます。

```python
with account.client("tokyo") as tokyo, account.client("virginia") as virginia:
    tokyo.container("orders").upsert_item({"id": "o9", "customerId": "c1", "total": 1})
    virginia.session_token = tokyo.session_token     # virginia でも o9 が読めるまで待つ
    print(virginia.container("orders").read_item("o9", "c1"))
```

`clear_session()` はトークンを捨てます。Session の読み取りが、自分の書き込みを待たなくなります。

## エラーと再送

| 例外 | 起きるとき |
| --- | --- |
| `WriteRejectedError` | 書き込みが条件で拒否された。`status` に理由、`results` に操作ごとの判定が入る |
| `KotoyError` | 要求が不正（未知のコンテナー、パーティションキーがない、構文エラーなど）、時間切れ、セッションが閉じた。`WriteRejectedError` の親クラス |

| `status` | 意味 | 対処 |
| --- | --- | --- |
| `conflict` | 同じ `id` がすでにある | `upsert_item` か `replace_item` を使う |
| `not_found` | 置き換え・削除の対象がない | — |
| `precondition_failed` | `if_match` の `_lsn` の後に、別の書き込みがあった | 読み直してから判断する |
| `throttled` | Bounded staleness の上限を超えて遅れているリージョンがあり、`throttle_timeout_ms` の間に追いつかなかった | 遅れているリージョン（停止など）を確認する |

### 結果が分からないとき

次の場合、書き込みは確定しているかもしれません。

- リーダーの交代中に `Failed RaftClientRequest …` で失敗した
- Strong の書き込みが `timeout: not every region has acknowledged LSN …` で失敗した（書き込みリージョンでは確定済み）
- 応答を受け取る前にプロセスや接続が切れた

書き込みには `request_id` を付けておき、同じ ID で送り直します。確定していれば初回の結果が返り、二重には書き込まれません。

```python
import uuid
request_id = uuid.uuid4()
try:
    orders.upsert_item(doc, request_id=request_id)
except KotoyError:
    orders.upsert_item(doc, request_id=request_id)   # 同じ ID。確定済みなら初回の結果が返る
```

`request_id` を省くと、クライアントが毎回新しい ID を付けます。結果を見て判断をやり直すときは、読み直してから新しい ID を使います。

## 状態を確認する

`client.status()` は、物理パーティションごとに、各リージョンの1メンバーが答えた状態を返します。

```python
for partition, regions in enumerate(client.status()):
    print(partition, {region: state.get("lsn") for region, state in regions.items()})
```

| 項目 | 意味 |
| --- | --- |
| `lsn` | そのリージョンが適用した最後の LSN |
| `global` | 全リージョンが適用済みと分かっている LSN。single region では `lsn` と同じ |
| `mode` | `writer`（書き込みリージョン）か `replica`。まだ書き込みがなければ `null` |
| `acks` | 書き込みリージョンだけ。各リージョンから報告された適用済み LSN |
| `applied` | そのメンバーが適用した Raft ログの位置 |
| `error` | そのリージョンのメンバーが答えなかった |

書き込みリージョンの `lsn` との差が、そのリージョンの遅れです。メンバーごとのロールや change feed は [Web コンソール](console.md)で見られます。

`client.wait_ready(timeout=60)` は、全リージョンの全グループにリーダーが立つまで待ちます。`LocalAccount` は起動時にこれを呼びます。
