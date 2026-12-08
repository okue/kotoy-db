# 設計の全体像

kotoy-db は、Azure Cosmos DB 風のドキュメントデータベースである。アイテム（JSON ドキュメント）をパーティションキーで物理パーティションに振り分け、物理パーティションごと・リージョンごとに Raft グループを置く。各メンバーは、確定したログを RocksDB に適用する。

実装は1つで、standalone・single region・multi region の違いは、グループのメンバー数とリージョン数だけである。用語は[基本の概念](../concepts.md)にある。

## 構成ごとに何が変わるか

| 構成 | 1件のアイテムの保存先 | 書き込みの確定 | 読み方 |
| --- | --- | --- | --- |
| standalone | 1メンバーの Raft グループ | 1台のログに書いた時点（過半数 1/1） | どの整合性レベルでも、その1台から読む |
| single region | 3メンバーの Raft グループ | 3台の過半数（2台）に複製した時点 | Strong・Bounded はログ経由、Session・Prefix・Eventual はメンバーの適用済み状態から |
| multi region | 上と同じグループを、リージョンごとに1つずつ持つ | パーティションごとに決めた書き込みリージョンのグループで確定。他のリージョンへは非同期に複製 | 整合性レベルで、待つ相手と読むメンバーが変わる |

![クライアントはゲートウェイを通して読み書きする。standalone は1メンバー、single region は3メンバーで確定し、multi region は書き込みリージョンから他リージョンへ change feed で複製する](architecture.svg)

## 1件の書き込みと読み取りの経路

1. **クライアント:** Python の `Client` は、自リージョンのゲートウェイ `kotoy gateway` を子プロセスとして起動し、標準入出力で JSON Lines をやり取りする。Web コンソールは、リージョンごとのゲートウェイを1つのプロセスに持つ。
2. **ゲートウェイ:** パーティションキーのハッシュで物理パーティションを選ぶ。書き込みは、そのパーティションの書き込みリージョンのグループへ `doc_write` として送る。読み取りとクエリは、整合性レベルに応じて自リージョンか書き込みリージョンへ送る。[Gateway](../../server/src/main/kotlin/kotoy/gateway/Gateway.kt)
3. **メンバー:** Ratis がログの順序を確定し、各メンバーの `PartitionStateMachine` が `DocumentPartition` に渡す。`DocumentPartition` は条件（存在、`if_match`）を検査して LSN を採番し、アイテム・LSN・change feed を `RocksReplica` に1つのバッチで保存する。[DocumentPartition](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt)
4. **複製（multi region）:** 他のリージョンでは、グループのリーダーで動く `Replicator` が書き込みリージョンの feed を読み、自グループのログで確定する。確定した LSN は `doc_ack` で書き込みリージョンに返す。[複製の流れ](multi-region.md#1件の書き込みが全リージョンに届くまで)

![kotoy node の1プロセスが、全パーティションの Raft メンバーを持つ。各メンバーは PartitionStateMachine、DocumentPartition、RocksReplica の順に命令を適用する。書き込みリージョン以外では、レプリケーターが change feed を取り込み、ack を返す](internals.svg)

## 読み進め方

1. [ストレージ](storage.md)で、アイテムが RocksDB のどのキーに入り、いつ永続化されるかを追う。
2. [Raft と冗長性](raft.md)で、1つのグループが1台または3台で何に耐えられるかを確認する。
3. [取引の分離と確定](transactions.md)で、同時更新を `if_match` とバッチでどう扱うかを追う。
4. [クエリの実行](query.md)で、SQL の WHERE と ORDER BY がどこで評価されるかを確認する。
5. [リージョン間の複製と整合性](multi-region.md)で、リージョン間の複製と整合性レベルの保証を確認する。

## モジュールとパッケージ

Gradle のプロジェクトは3つである。矢印は依存の向きを示す。`sql` はクエリの解析と評価だけを持ち、ストレージにも Raft にも依存しない。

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
    launch["kotoy.launch<br/>Launcher・runStart"]
    node["kotoy.node<br/>runNode・Replicator"]
    gateway["kotoy.gateway<br/>Gateway・runGateway"]
    console["kotoy.console<br/>Console・ConsoleServer・ProcessControl"]
    partition["kotoy.partition<br/>Member・PartitionStateMachine<br/>DocumentPartition・GroupClient"]
    topology["kotoy.topology<br/>Topology・キーの形式・擬似 RTT"]
    cli --> launch
    cli --> node
    cli --> gateway
    cli --> console
    launch --> console
    launch --> gateway
    launch -. "kotoy node を子プロセスで起動" .-> node
    console --> gateway
    node --> partition
    gateway --> partition
    console --> partition
    partition --> topology
    gateway --> topology
    node --> topology
```

| 変更したいこと | 主に扱う場所 | 守る契約 |
| --- | --- | --- |
| API と整合性レベル | `kotoy.gateway` の `Gateway` | 書き込みは書き込みリージョンへ送る。読み取りはアカウントより弱いレベルだけを受け付ける |
| 書き込みの判定と LSN | `kotoy.partition` の `DocumentPartition` | 判断はログに含まれる値だけで決める。どのメンバーで適用しても同じ結果にするため |
| Raft の命令とログ経由の読み取り | `kotoy.partition` の `Command`・`PartitionStateMachine` | 命令は 512 KiB まで。保留した読み取り（long poll）は、適用の後に起こす |
| リージョン間の複製 | `kotoy.node` の `Replicator` | 取り込みは LSN の欠番を作らない。ack は実際に確定した LSN 以下だけを送る |
| SQL の構文・関数 | `sql` の `Parser` と `Eval` | 評価は例外を投げない。ログ経由の読み取りでは、同じ評価がステートマシンの中で動くため |
| 保存形式 | `storage` の `RocksReplica` | アイテム・記録・適用位置を1つの同期 WriteBatch で保存する |
| 起動とプロセスの操作 | `kotoy.launch` の `Launcher` | メンバーは別プロセスで動かし、停止・凍結はシグナルで行う。`kotoy start` が止まればメンバーも止まる |
| 設定ファイル | `kotoy.topology` の `Topology` | 読み込み時に全条件を検証する。パーティションの決め方（ハッシュ）は変えない |
| Web コンソール | `kotoy.console` と `console.html` | Raft のメンバーを持たず、外から観察する。プロセスの操作は `ProcessControl` を渡されたときだけ。表示は文字列として扱い、HTML として解釈しない |

テストは、`storage` と `sql` の単体テスト、`server` の Raft グループの統合テスト（選挙・分断・スナップショット）、Python の統合テスト（`python/test_client.py`、`python/test_jepsen.py`）からなる。`./gradlew check` がすべてを実行する。
