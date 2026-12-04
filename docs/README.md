# kotoy-db ドキュメント

初めて使う場合は、CLI で書いた値を SQL で読み取る[クイックスタート](../README.md#クイックスタート)から始めてください。

[全体構成図（SVG）](architecture/architecture.svg) で、各クライアントからデータの保存先までを確認できます。

## 利用ガイド

| やりたいこと | ガイド |
| --- | --- |
| Kotlin/JVM アプリから接続して KVS と SQL を使う | [Kotlin クライアント](guides/kotlin-client.md) |
| Python で単一ノードを使う、複数接続で共有する、バックアップを復元する | [単一ノード](guides/single-node.md) |
| 同じデータを3メンバーに複製し、読み取り整合性を選ぶ | [Raft グループ](guides/cluster.md) |
| キー範囲を複数グループに分け、グループをまたいで取引する | [範囲分割と分散取引](guides/ranges.md) |

## 障害時に確認すること

| 状況 | 確認手順 |
| --- | --- |
| 単一ノードのコミット中に切断された | 新しい接続で対象キーの値を確認します。[トランザクション](guides/single-node.md#トランザクション) |
| 単一ノードのバックアップを開きたい | 保存したチェックポイントを別の DB ディレクトリとして開きます。[チェックポイントと復元](guides/single-node.md#チェックポイントと復元) |
| Raft のリーダーが停止した | 残るメンバーの役割と任期を確認し、停止したメンバーを元の引数で起動します。[状態確認と再起動](guides/cluster.md#固定3ノードの起動と状態確認) |
| 分散取引のコミット結果が分からない | 同じ論理 DB に再接続し、元の要求 UUID を `receipt` に渡します。[単一グループ](guides/cluster.md#分散-python-セッション) · [複数グループ](architecture/range-transactions.md#serializable-と2相コミット) |

## アーキテクチャ

- [システム設計](architecture/overview.md) — 単一ノード・複製・範囲分割の比較、全体図、読み進め方
- [ストレージと復旧](architecture/storage.md) — WAL、memtable、SSTable、レプリカの保存形式
- [Raft と冗長性](architecture/raft.md) — 過半数、読み取り整合性、分断と再起動
- [トランザクション](architecture/transactions.md) — ロックと楽観的検証、競合の例、応答喪失時の判断
- [SQL の読み取り最適化](architecture/reads.md) — WHERE の変換、キー順の LIMIT、分散時の走査量
- [範囲配置と分散取引](architecture/range-transactions.md) — 配置世代、分割中の復旧、2相コミット、障害テスト

## 性能とロードマップ

- [単一ノードの性能](performance/single-node.md) — ローカル接続、SQL pushdown、compaction 中の混合負荷
- [分散構成の性能](performance/distributed.md) — Raft 複製の遅延、範囲分割前後のスループット、再現手順
- [ロードマップ](roadmap.md) — 実装済みの機能と今後の検証項目
