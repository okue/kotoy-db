# kotoy-db ドキュメント

## How to use

[利用ガイド](guides/README.md)では、単一ノードでテーブルを作り、最初の1行を保存して読み取ります。ブラウザーで試す場合は [Web コンソールの手順](guides/cluster.md#web-ui-で読み書きと複製を観察する)から始めてください。

[Python と単一ノード](guides/single-node.md) · [Kotlin クライアント](guides/kotlin-client.md) · [単一 Raft グループ](guides/cluster.md) · [範囲分割と分散取引](guides/ranges.md) · [障害時の確認手順](guides/README.md#障害時に確認すること)

## アーキテクチャとしくみ

[設計の全体像](architecture/overview.md)では、単一ノード・単一 Raft グループ・複数グループで、1件の更新の保存先と確定条件がどう変わるかを説明します。

| 知りたいこと | 設計文書 |
| --- | --- |
| テーブル定義と行はどのキーに保存されるか | [SQL テーブルと column family](architecture/storage.md#sql-テーブルと-column-family) |
| SQL の WHERE と LIMIT はどこで評価されるか | [読み取り経路と最適化](architecture/reads.md) |
| クラッシュしても成功済みの書き込みが残るのはなぜか | [WAL、memtable、SSTable](architecture/storage.md#put-の成功から-sstable-ができるまで) |
| 過半数での確定とレプリカの読み取りはどう関係するか | [Raft と冗長性](architecture/raft.md) |
| 同時更新やグループ間の部分確定をどう防ぐか | [取引の分離](architecture/transactions.md) · [範囲分割と2相コミット](architecture/range-transactions.md) |

## 性能とロードマップ

[単一ノードの測定結果](performance/single-node.md) · [分散構成の測定結果](performance/distributed.md) · [実装済みの機能とロードマップ](roadmap.md)
