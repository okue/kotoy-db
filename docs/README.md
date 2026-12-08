# kotoy-db

kotoy-db は、Kotlin/JVM で書いた Azure Cosmos DB 風のドキュメントデータベースです。パーティションキー付きの JSON ドキュメントを Raft グループで複製し、Cosmos DB 風の SQL で検索します。分散データベースのしくみを手元で動かして確かめるために作っています。

- **1つの実装、3つの構成:** 1台で動かす standalone、3台で複製する single region、リージョン間で非同期に複製する multi region。違いは設定ファイルのリージョン数とメンバー数だけです。
- **5つの整合性レベル:** Strong から Eventual まで、Cosmos DB と同じ5段階です。読み取りごとに弱めることもできます。
- **観察できる:** Web コンソールでメンバーを止め、リーダーの交代や複製の遅れを画面で確かめられます。障害を注入して整合性の約束を検査するツールもあります。

## 5分で試す

JDK 25 と Python 3.9 以降を用意し、リポジトリのルートで実行します。

```sh
./gradlew :server:installDist
server/build/install/kotoy/bin/kotoy start ./multi --regions tokyo,osaka --members 3 --rtt tokyo/osaka=10
```

出力の `"console"` の URL をブラウザーで開き、データページの「サンプルを 20 件書き込む」を押します。概要ページで tokyo のリーダーを「一時停止」すると、数秒で別のメンバーがリーダーになる様子が見えます。

アプリからは、`kotoy start` が書いた `topology.json` を `Client` に渡して読み書きします。

```python
from kotoydb import Client

with Client("./multi/topology.json", "osaka") as client:
    orders = client.container("orders")          # パーティションキーは /customerId
    orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})
    print(orders.query_items("SELECT c.id, c.total FROM c WHERE c.total >= @min", parameters={"@min": 10}))
```

`PYTHONPATH=python` を付けて実行します。同じディレクトリで `kotoy start` を実行し直せば、そのデータを開き直します。

## 文書の地図

| 知りたいこと | ページ |
| --- | --- |
| 用語（パーティション、LSN、global LSN、整合性レベル） | [基本の概念](concepts.md) |
| 構成の選び方と起動 | [構成を選んで起動する](guides/README.md) |
| 読み書き、整合性レベル、エラーと再送 | [Python から読み書きする](guides/python.md) |
| SQL の書き方 | [SQL クエリ](guides/sql.md) |
| 画面で状態を見る、障害を起こす | [Web コンソール](guides/console.md) |
| メンバー・ゲートウェイ・コンソールを1つずつ起動する | [プロセスを手で起動する](guides/manual.md) |
| 整合性の約束を障害下で検査する | [Jepsen 風に整合性を検査する](guides/jepsen.md) |
| コマンド、設定ファイル、プロトコル、API の一覧 | [kotoy コマンド](reference/cli.md) · [topology.json](reference/topology.md) · [ゲートウェイのプロトコル](reference/protocol.md) · [Python API](reference/python.md) |
| しくみ | [設計の全体像](architecture/overview.md) |
| 速さ | [1リージョン](performance/single-region.md) · [複数リージョン](performance/multi-region.md) |
| できること・できないこと | [機能とロードマップ](roadmap.md) |

## しくみを読む

| 疑問 | 設計文書 |
| --- | --- |
| アイテムは RocksDB のどのキーに保存されるか | [ストレージ](architecture/storage.md) |
| クラッシュしても成功済みの書き込みが残るのはなぜか | [書き込みの成功から SSTable ができるまで](architecture/storage.md#書き込みの成功から-sstable-ができるまで) |
| 3台の過半数で確定するとはどういうことか | [Raft と冗長性](architecture/raft.md) |
| 同時更新をどう防ぐか | [取引の分離と確定](architecture/transactions.md) |
| SQL の WHERE と ORDER BY はどこで評価されるか | [クエリの実行](architecture/query.md) |
| リージョン間の非同期複製で、各整合性レベルの保証がなぜ成り立つか | [リージョン間の複製と整合性](architecture/multi-region.md) |
