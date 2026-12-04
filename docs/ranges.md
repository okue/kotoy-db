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

## 配置の変更と復旧

コーディネーターの Raft ログでカタログ変更を直列化する。カタログには範囲の下限と担当グループ、配置世代、操作の通番、進行中の操作を保存する。ゲートウェイは要求の世代と現行世代が一致するときに更新を受け付ける。`single_range=True` の取引は、読み取りキー・走査範囲・書き込みキーが複数の担当にまたがれば、参加者に書く前に `cross_range` で中止する。

分割は、移動元の上側の範囲を未使用のグループへ移す。移動先で1行を確定した後に移動元から削除し、全行の移動が終わってから配置世代を進める。途中で値が物理的に両方にある間、RangeDB は新たな読み取り結果を公開しない。古い実行者による遅延書き込みは、参加者に保存した通番を使って排除する。切断後は同じ要求 UUID で分割を再送できる。

## Serializable と2相コミット

1. 取引中はキーの読み取り値、範囲走査の両端と結果の SHA-256、書き込み予定を収集する。ダイジェストはキー順に、各キーと値の UTF-8 長とバイト列を入力する。取引内の上書き・削除はクライアントで重ねる。
2. コーディネーターは要求 UUID と操作内容を永続化する。各参加者の準備レコードには操作の通番と、その参加者が担当する書き込み予定を格納する。
3. すべての準備が完了した時点で、観測したキーと範囲を再検証する。範囲への挿入・削除、値の変更も対象になる。一致すれば commit、異なれば abort をコーディネーターの Raft グループに記録する。
4. 各参加者は永続化された決定に従う。データ適用と準備レコードの解消を同じ RocksDB バッチに書く。全参加者の処理後、要求 UUID に対応する結果を保存し、進行中の操作を解除する。

読み取りは処理の前後でカタログを照合する。途中で別の操作が始まれば結果を捨てて再試行する。scan は各範囲からキー順に最大32件ずつ読み、利用者の両端を含む境界と LIMIT を全範囲で適用する。SELECT は文全体でこの検証を行う。取引内の scan は保留中の変更を反映するため指定区間を検証し、最後に LIMIT を適用する。

接続やゲートウェイが失われても、次のアクセスが進行中の操作を引き継ぐ。応答を失った場合は `receipt(request_id)` か同じ UUID での再送で確定結果を確認できる。異なる操作には新しい UUID を使う。

## 適用範囲と検証

コーディネーターは同時に1つの変更を進める。参加グループの過半数に到達できない間は、準備済みの取引が残り、後続の操作も待機またはエラーになる。ループバック上の信頼されたグループを対象とし、複数ホストでの運用や負荷分散性能は未検証。現実装の上限はキー4 KiB、取引要求の内部 JSON 表現32 KiB、範囲一覧16 KiB。

- RocksDB の再オープンを使い、分割の6つの永続化境界と、commit・abort それぞれの7つの境界で停止と再送を検証する。[境界テスト](../raft/src/test/kotlin/kotoy/raft/range/RangeRecoveryTest.kt)
- 独立した2つの Raft グループで、分割先にコピーした直後と片側の参加者が更新した直後に全6メンバーを再起動する。[Raft 復旧テスト](../raft/src/test/kotlin/kotoy/raft/range/RaftRangeRestartTest.kt)
- Python と6つの JVM を使い、境界キー・補助平面文字の順序、LIMIT、SQL、競合、並行 scan、全プロセス強制終了後の復旧を検証する。[Python 統合テスト](../python/test_ranges.py)
