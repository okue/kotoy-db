# 設計の全体像

kotoy-db は、Azure Cosmos DB 風のドキュメントデータベースである。アイテム（JSON ドキュメント）をパーティションキーで物理パーティションに振り分け、物理パーティションごと・リージョンごとに Raft グループを置く。各メンバーは、確定したログを RocksDB に適用する。

実装は1つで、standalone・single region・multi region の違いは、グループのメンバー数とリージョン数だけである。用語は[基本の概念](../concepts.md)にある。

## 構成ごとに何が変わるか

| 構成 | 1件のアイテムの保存先 | 書き込みの確定 | 読み方 |
| --- | --- | --- | --- |
| standalone | 1メンバーの Raft グループ | 1台のログに書いた時点（過半数 1/1） | どの整合性レベルでも、その1台から読む |
| single region | 3メンバーの Raft グループ | 3台の過半数（2台）に複製した時点 | Strong・Bounded はログ経由、Session・Prefix・Eventual はメンバーの適用済み状態から |
| multi region | 上と同じグループを、リージョンごとに1つずつ持つ | パーティションごとに決めた書き込みリージョンのグループで確定。他のリージョンへは非同期に複製 | 整合性レベルで、待つ相手と読むメンバーが変わる |

![クライアントはドライバーを通して読み書きする。standalone は1メンバー、single region は3メンバーで確定し、multi region は書き込みリージョンから他リージョンへ change feed で複製する](architecture.svg)

## 1件の書き込みと読み取りの経路

1. **クライアント:** Python の `Client` は、自リージョンのドライバー `kotoy driver` を子プロセスとして起動し、標準入出力で JSON Lines をやり取りする。Web コンソールは、リージョンごとのドライバーを1つのプロセスに持つ。
2. **ドライバー:** パーティションキーのハッシュで物理パーティションを選ぶ。書き込みは、そのパーティションの書き込みリージョンのグループへ `doc_write` として送る。読み取りとクエリは、整合性レベルに応じて自リージョンか書き込みリージョンへ送る。[Driver](../../server/src/main/kotlin/kotoy/driver/Driver.kt)
3. **メンバー:** Ratis がログの順序を確定し、各メンバーの `PartitionStateMachine` が `DocumentPartition` に渡す。`DocumentPartition` は条件（存在、`if_match`）を検査して LSN を採番し、アイテム・インデックス・LSN・change feed を `RocksReplica` に1つのバッチで保存する。[DocumentPartition](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt)
4. **複製（multi region）:** 他のリージョンでは、グループのリーダーで動く `Replicator` が書き込みリージョンの feed を読み、自グループのログで確定する。確定した LSN は `doc_ack` で書き込みリージョンに返す。[複製の流れ](multi-region.md#1件の書き込みが全リージョンに届くまで)

書き込み・複製・ack はパーティションの epoch を運び、メンバーは自分の epoch と違うものを拒否する。

![kotoy node の1プロセスが、全パーティションの Raft メンバーを持つ。各メンバーは PartitionStateMachine、DocumentPartition、RocksReplica の順に命令を適用する。書き込みリージョン以外では、レプリケーターが change feed を取り込み、ack を返す](internals.svg)

## 構成を変える経路

書き込みリージョンとメンバーは、`kotoy control` か `kotoy start` の中の `ControlPlane` が変える。構成は `ControlStore` の Raft グループ（1レプリカか、3つのサイトに置く3レプリカ）で複製し、変えるのはそのリーダーだけである。コントロールプレーンは読み書きの経路に入らない。`kotoy control` のレプリカが止まっても、動いているメンバーとクライアントの読み書きは続き、フェイルオーバーとメンバーの変更ができなくなるだけである。`kotoy start` は1台のマシンでメンバーも起動しているので、止まるとメンバーも止まる。ただし自動フェイルオーバーを有効にした multi region では、書き込みリージョンはコントロールプレーンのリースの間だけ書き込む。

```mermaid
flowchart LR
    UI["Web コンソール・Account"] -- "POST /api/failover<br/>/api/members" --> CP["ControlPlane<br/>（リーダーのレプリカ）"]
    CP -- "version を比べて書き込む" --> S[("ControlStore<br/>Raft グループ")]
    CP -- "doc_fence・doc_epoch<br/>setConfiguration" --> G["各パーティションの<br/>Raft グループ"]
    S -- "各レプリカが適用" --> F[("topology.json")]
    F -. "同じマシン: ファイルの変化を見る" .-> D["ドライバー"]
    S -. "ほかのホスト: GET /api/topology（long poll）" .-> N["kotoy node<br/>（Replicator）"]
    N -- "POST /api/lease" --> CP
```

- **構成の配布:** `topology.json` のパスを渡されたプロセスは、そのファイルを見張る（`TopologyFile`）。コントロールプレーンの URL を渡されたプロセスは、コントロールプレーンのレプリカのどれかから `GET /api/topology` で構成を読み、`version` が変わるまで要求を待たせておく（`RemoteTopology`）。答えないレプリカは飛ばし、どれも答えない間は最後に受け取った構成を使い続ける。[ホストに置いて起動する](../guides/README.md)
- **先に決定、次にグループ:** フェイルオーバーは、移すという決定を構成に記録してから、移動先のグループで `doc_epoch` を確定する。決定の後でリーダーが止まっても、次のリーダーが続きを行う。ドライバーとレプリケーターが古い構成のままでも、古い epoch の書き込みはグループが拒否する。[フェイルオーバー](multi-region.md#フェイルオーバー)
- **リース:** 自動フェイルオーバーを有効にした multi region では、書き込みリージョンのリーダーがリースを借り続ける。切り離された書き込みリージョンは、ほかのリージョンが書き込みを始める前に止まる。[書き込みのリース](multi-region.md#書き込みのリース)
- **調整:** リーダーが 1 秒ごとに全グループの epoch とリーダーを確かめる。古い epoch で戻ったリージョンを複製先に切り替え、記録したまま始まっていない epoch を始め、計画フェイルオーバーで止めたまま残ったリージョンの停止を解き、自動フェイルオーバーの条件を判定する。別のスレッドで、各グループの Raft の構成を構成のメンバーにそろえる。
- **メンバー:** 全パーティションのグループへの `setConfiguration` を行う。`kotoy start` ではプロセスの起動・停止も行う。`kotoy control` では、新しいメンバーを構成に記録し、そのホストで起動して応答したら加える。[メンバーの追加・削除・交換](raft.md#メンバーの追加削除交換)

## 読み進め方

実験とコードを交えて学ぶ順番は、[学習の進め方](../learning/README.md)にある。設計文書だけを読むなら、次の順がよい。

1. [ストレージ](storage.md)で、アイテムが RocksDB のどのキーに入り、いつ永続化されるかを追う。
2. [Raft と冗長性](raft.md)で、1つのグループが1台または3台で何に耐えられるかを確認する。
3. [トランザクションの分離と確定](transactions.md)で、同時更新を `if_match` とバッチでどう扱うかを追う。
4. [クエリの実行](query.md)で、SQL をどう解析・評価し、WHERE と ORDER BY をどこで処理するかを確認する。
5. [リージョン間の複製と整合性](multi-region.md)で、リージョン間の複製、整合性レベルの保証、フェイルオーバーを確認する。

## モジュールとパッケージ

Gradle のプロジェクトは3つである。矢印は依存の向きを示す。`sql` はクエリの解析と評価だけを持つ自前の処理系で、ストレージにも Raft にも依存しない（[SQL の処理系](query.md#sql-の処理系)）。

```mermaid
flowchart LR
    server["server<br/>kotoy コマンド"] --> sql["sql<br/>Cosmos DB 風 SQL"]
    server --> storage["storage<br/>RocksReplica"]
    server --> ratis["Apache Ratis"]
    storage --> rocks["RocksDB"]
```

`server` の中は、プロセスの種類と層でパッケージを分けている。

```mermaid
flowchart TB
    cli["kotoy.cli<br/>Main（サブコマンドの振り分け）"]
    launch["kotoy.launch<br/>Launcher・ControlPlane・runAccount"]
    node["kotoy.node<br/>runNode・Replicator"]
    driver["kotoy.driver<br/>Driver・runDriver"]
    console["kotoy.console<br/>Console・ConsoleServer・AccountControl"]
    partition["kotoy.partition<br/>Member・PartitionStateMachine<br/>DocumentPartition・IndexKeys・GroupClient"]
    topology["kotoy.topology<br/>Topology・TopologyFile・RemoteTopology<br/>キーの形式・擬似 RTT"]
    cli --> launch
    cli --> node
    cli --> driver
    cli --> console
    launch --> console
    launch --> partition
    launch --> driver
    launch --> topology
    launch -. "kotoy node を子プロセスで起動" .-> node
    console --> driver
    node --> partition
    driver --> partition
    console --> partition
    partition --> topology
    driver --> topology
    node --> topology
```

| 変更したいこと | 主に扱う場所 | 守る契約 |
| --- | --- | --- |
| API と整合性レベル | `kotoy.driver` の `Driver` | 書き込みは書き込みリージョンへ送る。読み取りはアカウントと同じか、より弱いレベルだけを受け付ける |
| 書き込みの判定と LSN | `kotoy.partition` の `DocumentPartition` | 判断はログに含まれる値だけで決める。どのメンバーで適用しても同じ結果にするため |
| Raft の命令とログ経由の読み取り | `kotoy.partition` の `Command`・`PartitionStateMachine` | 命令は 512 KiB まで。保留した読み取り（long poll）は、適用の後に起こす |
| リージョン間の複製 | `kotoy.node` の `Replicator` | 取り込みは LSN の欠番を作らない。ack は実際に確定した LSN 以下だけを送る |
| SQL の構文・関数 | `sql` の `Parser` と `Eval` | 評価は例外を投げない。型の合わない値が1件あるだけでクエリ全体を失敗させず、Cosmos DB と同じく `undefined` として扱うため |
| 保存形式 | `storage` の `RocksReplica` | アイテム・記録・適用位置を1つの同期 WriteBatch で保存する |
| 起動とプロセスの操作 | `kotoy.launch` の `Launcher` | メンバーは別プロセスで動かし、停止・凍結はシグナルで行う。`kotoy start` が止まればメンバーも止まる |
| フェイルオーバーとメンバーの変更 | `kotoy.launch` の `ControlPlane` | 書き込みリージョンを移すときは、先に決定を構成に記録し（各レプリカが `topology.json` に書き出す）、その後で移動先のグループの `doc_epoch` を確定する。メンバーは全パーティションのグループで同じにそろえ、`topology.json` を望む構成として各グループの構成を合わせる |
| 構成の配布 | `kotoy.topology` の `TopologyFile`・`RemoteTopology`、`kotoy.console` の `/api/topology` | 書き換えるたびに `version` を上げる。受け取る側は、取れないときに最後の構成を使い続ける |
| セカンダリーインデックス | `kotoy.partition` の `IndexKeys` と `DocumentPartition` | インデックスはアイテムと同じ WriteBatch で更新する。インデックスで引いたアイテムにも WHERE をかけ直す |
| 設定ファイル | `kotoy.topology` の `Topology` | 読み込み時に全条件を検証する。パーティションの決め方（ハッシュ）は変えない |
| Web コンソールと HTTP API | `kotoy.console` と `console.html` | Raft のメンバーを持たず、外から観察する。フェイルオーバーとメンバーの変更は `AccountControl`（`ControlPlane`）を渡されたときだけ、プロセスの操作は `kotoy start` のときだけ。ループバック以外で待ち受けるときはトークンを求める。表示は文字列として扱い、HTML として解釈しない |

テストは、`storage` と `sql` の単体テスト、`server` の単体テスト（`topology.json` の検証など）と Raft グループの統合テスト（選挙・分断・スナップショット）、Python の統合テスト（`python/test_client.py`、`python/test_operations.py`、`python/test_control.py`、`python/test_partition.py`、`python/test_jepsen.py`）からなる。`./gradlew check` がすべてを実行する。
