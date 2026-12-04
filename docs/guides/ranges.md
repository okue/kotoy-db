# 範囲分割と複数グループの取引

`RangeDB` は、1つの論理 KVS をキー範囲ごとに Raft グループへ配置する。最初は全キーをコーディネーターグループが担当する。範囲の下限を含み、上限は次の範囲の下限である。キーの順序は単一ノードと同じ JVM の文字列順。たとえば `m` で分割すると `m` 自体は新しいグループに入る。

## 起動と利用

以下は初めて分割する場合の例です。同じホストに2グループ、計6メンバーを起動します。

1. [Raft グループの利用ガイド](cluster.md)の手順で CLI と Python クライアントを用意し、ポート 7911〜7913 の3メンバーを起動します。そのまま稼働させておきます。
2. リポジトリのルートを開いた端末をさらに3つ用意し、次のコマンドを各端末で1行ずつ実行します。こちらが分割先のグループです。

```sh
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-b1 03cb0823-460c-42c5-9548-9ef18bf3f21f 1 7921 7922 7923
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-b2 03cb0823-460c-42c5-9548-9ef18bf3f21f 2 7921 7922 7923
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-b3 03cb0823-460c-42c5-9548-9ef18bf3f21f 3 7921 7922 7923
```

Python を実行するディレクトリに、次の内容で `topology.json` を保存します。グループ UUID とポート順は起動時の引数に合わせます。

```json
{
  "coordinator": "a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f",
  "groups": {
    "a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f": [7911, 7912, 7913],
    "03cb0823-460c-42c5-9548-9ef18bf3f21f": [7921, 7922, 7923]
  }
}
```

## 範囲を分割して取引する

新規の DB で実行してください。`account/m` を境界に分割してから、別々のグループに配置された口座の間で 10 を移します。

```python
from uuid import uuid4
from kotoydb.ranges import RangeDB

with RangeDB("topology.json") as db:
    db.put("account/a", "100")
    db.put("account/z", "0")
    epoch = db.catalog()["epoch"]
    db.split("account/m", "03cb0823-460c-42c5-9548-9ef18bf3f21f", epoch=epoch)

    request = uuid4()
    with db.transaction(request_id=request) as tx:
        left = int(tx.get("account/a"))
        right = int(tx.get("account/z"))
        tx.put("account/a", str(left - 10))
        tx.put("account/z", str(right + 10))

    print(db.receipt(request))
    print(db.scan("account/a", "account/z", limit=2))
    print(db.query("SELECT k, v FROM kv ORDER BY k LIMIT 2"))
```

最後の scan は `[("account/a", "90"), ("account/z", "10")]` を返します。再接続して結果だけを確認する場合は、同じトポロジーで `db.scan` を実行します。

コーディネーター UUID が論理 DB を識別する。同じトポロジーで再接続すれば同じデータが見える。既存の `ClusterDB` と `RangeDB` は名前空間が独立している。分割で移動する対象は `RangeDB` に保存した行である。複数グループの読取りは Strong、SQL は自動コミットの SELECT に対応する。単一グループの Session・Eventual は引き続き `ClusterDB` で使える。

分割の途中で停止した場合や、取引の応答を失った場合の挙動は、[配置の変更と復旧](../architecture/range-transactions.md#配置の変更と復旧)と[2相コミット](../architecture/range-transactions.md#serializable-と2相コミット)を参照してください。
