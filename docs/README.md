# kotoy-db

kotoy-db は、Kotlin/JVM で書いた Azure Cosmos DB 風のドキュメントデータベースです。パーティションキー付きの JSON ドキュメントを Raft グループで複製し、Cosmos DB 風の SQL で検索します。分散データベースの仕組みを手元で動かして確かめるために作っています。

- **1つの実装、3つの構成:** 1台で動かす standalone、3台で複製する single region、リージョン間で非同期に複製する multi region。違いは設定ファイルのリージョン数とメンバー数だけです。
- **5つの整合性レベル:** Strong から Eventual まで、Cosmos DB と同じ5段階です。読み取りごとに弱めることもできます。
- **動かしたまま構成を変える:** 物理パーティションごとの書き込みリージョンを、計画・強制・自動のフェイルオーバーで移せます。メンバーの追加・削除・交換も、アカウントを止めずに行えます。
- **セカンダリインデックス:** 宣言したパスにインデックスを作ります。そのパスの等値・範囲・IN の条件では、条件に合うアイテムだけを読みます。
- **1台でも複数ホストでも:** `kotoy start` は全メンバーを1台のマシンで動かします。`kotoy control` を使うと、メンバーを別々のホストに置けます。
- **観察できる:** Web コンソールでメンバーを止め、リーダーの交代、複製の遅れ、フェイルオーバーを画面で確かめられます。障害を注入して整合性の約束を検査するツールもあります。

## 5分で試す

JDK 25 と Python 3.9 以降を用意し、リポジトリーのルートで実行します。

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

`PYTHONPATH=python` を付けて実行します。同じディレクトリーで `kotoy start` を実行し直せば、そのデータを開き直します。

## 文書の地図

| 知りたいこと | ページ |
| --- | --- |
| 用語（パーティション、LSN、global LSN、整合性レベル） | [基本の概念](concepts.md) |
| 構成の選び方と起動 | [構成を選んで起動する](guides/README.md) |
| 読み書き、整合性レベル、エラーと再送 | [Python から読み書きする](guides/python.md) |
| SQL の書き方 | [SQL クエリ](guides/sql.md) |
| 画面で状態を見る、障害を起こす | [Web コンソール](guides/console.md) |
| 書き込みリージョンを移す、メンバーを足し引きする | [動かしたまま構成を変える](guides/operations.md) |
| メンバーを別々のホストに置く | [複数のホストで動かす](guides/multi-host.md) |
| メンバー・ドライバー・コンソールを1つずつ起動する | [プロセスを手で起動する](guides/manual.md) |
| 整合性の約束を障害下で検査する | [Jepsen 風に整合性を検査する](guides/jepsen.md) |
| コマンド、設定ファイル、プロトコル、API の一覧 | [kotoy コマンド](reference/cli.md) · [topology.json](reference/topology.md) · [ドライバーのプロトコル](reference/protocol.md) · [Python API](reference/python.md) |
| 仕組み | [設計の全体像](architecture/overview.md) |
| 速さ | [1リージョン](performance/single-region.md) · [複数リージョン](performance/multi-region.md) |
| できること・できないこと | [機能とロードマップ](roadmap.md) |

## 仕組みを読む

| 疑問 | 設計文書 |
| --- | --- |
| JSON のアイテムは RocksDB にどんなキーと値で保存されるか | [1件の書き込みで保存するキーと値](architecture/storage.md#1件の書き込みで保存するキーと値) |
| クラッシュしても成功済みの書き込みが残るのはなぜか | [書き込みの成功から SSTable ができるまで](architecture/storage.md#書き込みの成功から-sstable-ができるまで) |
| 3台の過半数で確定するとはどういうことか | [Raft と冗長性](architecture/raft.md) |
| 同時更新をどう防ぐか | [トランザクションの分離と確定](architecture/transactions.md) |
| SQL をどう解析・評価するか、WHERE と ORDER BY をどこで処理するか、インデックスをいつ使うか | [クエリの実行](architecture/query.md) |
| リージョン間の非同期複製で、各整合性レベルの保証がなぜ成り立つか | [リージョン間の複製と整合性](architecture/multi-region.md) |
| フェイルオーバーで書き込みリージョンが2つにならないのはなぜか | [フェイルオーバー](architecture/multi-region.md#フェイルオーバー) |
| 動いているグループにメンバーをどう加えるか | [メンバーの追加・削除・交換](architecture/raft.md#メンバーの追加削除交換) |
