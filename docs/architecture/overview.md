# kotoy-db の設計

KV 操作と SQL はストレージの読み書きに変換される。単一ノードでは RocksDB が更新を確定し、分散構成では Apache Ratis が各 Raft グループで適用する命令の順序を確定する。Calcite は SELECT の計画と実行を担当する。

## 構成ごとに何を分散するか

| 構成 | 1つのキーの保存先 | 更新の確定単位 | クライアントが選べる読み方 |
| --- | --- | --- | --- |
| 単一ノード | 1プロセスが開く RocksDB | 1ストアの同期書き込みバッチ | 同じストアの確定状態、取引内では自分の変更を含む |
| ClusterDB | 固定3メンバーの1グループに同じキー空間を複製 | グループ内の過半数でログを確定 | 自動コミットの get・SELECT は Strong、Session、Eventual |
| RangeDB | キー範囲ごとに担当グループを選び、その3メンバーに複製 | 各グループの Raft と、グループ間の2相コミット | カタログを照合した Strong の get・scan・SELECT |

両グループにまたがる取引では各参加グループの過半数と、決定を記録するコーディネーターグループの過半数が必要になる。コーディネーターもデータを担当できる。ClusterDB と RangeDB のキー空間は独立している。

## 接続とデータ配置

![RangeDB からゲートウェイを経由し、キー範囲を担当する2つの Raft グループに接続する経路](architecture.svg)

図は `account/m` で分割した例。ゲートウェイは A の配置カタログを参照し、`account/a` を A に、境界キー `account/m` と `account/z` を B に振り分ける。各グループは独立してログを複製し、各メンバーが自分の RocksDB に適用する。

## 読み進め方

1. [ストレージ](storage.md)で、1件の put がいつ永続化され、SSTable になるかを追う。
2. [Raft と冗長性](raft.md)で、その put を3メンバーに複製した場合の成功条件と読み取りの鮮度を確認する。
3. [取引の分離](transactions.md)と[範囲取引](range-transactions.md)で、送金中の競合・障害をどう扱うかを追う。
4. [読み取り最適化](reads.md)で、同じ WHERE・LIMIT でも構成により走査量が変わる理由を確認する。

## 内部構成とリクエストの流れ

![RangeDB 内部で Apache Calcite が SELECT を評価し、Apache Ratis がグループごとの命令を複製し、RocksDB が適用結果を保存する流れ](internals.svg)

- **読み取り** — たとえば `SELECT v FROM kv WHERE k = ?` はゲートウェイの Calcite で実行する。`KeyValueTable` がキーの等価条件を一点検索に変換し、`RangeDatabase` の reader が担当グループに読み取り命令を送る。読み取り前後でカタログが変われば文全体を再実行する。一部のキー順 LIMIT は専用経路を使う。[読み取り最適化](reads.md)
- **書き込み** — 範囲をまたぐ KVS 取引では、ゲートウェイが各グループへ準備や適用の命令を送る。Ratis はグループごとに命令の順序を確定し、各メンバーの `DatabaseStateMachine` が `RocksReplica` に渡す。複数グループの結果をそろえるのは `RangeDatabase` の2相コミットである。[分散取引の設計](range-transactions.md)

## モジュール構成

Kotlin の `client` モジュールは JSON Lines を使って CLI サーバーに TCP 接続する。ストレージや SQL の実装をクライアントに組み込む必要はない。

矢印は本番コードの Gradle プロジェクト依存を示す。CLI と Raft ノードの起動時に RocksDB 実装を選ぶ。SQL のテストでは実際の RocksDB を使う。

![cli と raft から sql・storage を経由して storage-api に至るモジュール依存](module-dependencies.svg)

| 変更したいこと | 主に扱う場所 | 守る契約 |
| --- | --- | --- |
| エンジンの追加 | 単一ノードは `StorageEngine` と `DatabaseStore`、複製は `ReplicatedStateMachine` を実装する | キー順・両端を含む走査・取引の原子性。複製ではログ位置と更新の同時永続化、チェックポイントからの再開も必要 |
| SQL のプラン・pushdown | `sql` の `SqlSession` と Calcite アダプター | 組み込み KV は `KeyValueReader` と `KeyValueStore`、ユーザーテーブルは `TableRecords` を介してデータを扱う。エンジン固有の型は SQL に渡さない |
| クライアント通信 | 単一ノードは `cli` の `DatabaseSession`、Python は `_transport.py` | セッションごとの操作順と切断時の終了処理を保つ |
| 範囲分割・分散取引 | `raft.range` の `RangeDatabase` | グループごとの順序付き読み取り・ページ走査・原子的な比較更新を `RangeGroup` が提供する。読んだ結果はカタログの再検証後に返す |

`RangeSession` は要求を解釈して SQL を実行する。範囲をまたぐ SELECT では、文全体を `RangeDatabase.consistentRead` の中で評価する。カタログが変わると文を再実行するため、このコールバックは読み取り専用とする。分割の移動順序、2相コミットの決定、再試行を引き継ぐ条件は範囲分割の設計にまとめた。[範囲分割と複数グループの取引](range-transactions.md)

### モジュール変更時の互換性

- `sql` の公開クラス `KeyValueTable` は Calcite の `FilterableTable` を実装する。この型を使う Kotlin 呼び出し元には Calcite が必要なので、Gradle では Calcite を API 依存にしている。
- 範囲取引の `Catalog`、`Operation`、参加者の準備レコードは再起動後に JSON から復元する。フィールド名を変える場合は、既存カタログと進行中の取引も新しい実装で読めるようにする必要がある。復旧の検証箇所は [RangeRecoveryTest](../../raft/src/test/kotlin/kotoy/raft/range/RangeRecoveryTest.kt) にある。

## クライアント通信とセッション

サーバーの `DatabaseSession` は KVS 操作、SQL 実行、トランザクションの開始・終了を提供する。現在の `JsonLinesSession` は入力をこれらの操作に変換し、結果やエラーを JSON で返す。TCP と標準入出力は同じアダプターを使う。

通信方式を追加する場合は、論理セッションごとに `DatabaseSession` を作り、その操作と終了処理を同じ所有スレッドで順に実行する。切断時はセッションを閉じて未確定の変更をロールバックする。この契約はストレージのトランザクションがスレッド所有のロックを使うために必要となる。

Python の `KotoyDB` は操作とトランザクション単位の排他制御を担当し、接続・要求送信・応答の復号・切断を内部のトランスポートに委譲する。

### ストレージと SQL の境界

CLI の入口がエンジンを1回選ぶ。起動とチェックポイントコマンドは `StorageEngine.open` を呼び、返された `DatabaseStore` の寿命を管理する。エンジンを追加する際は open の新規作成可否、チェックポイント、close と KVS の契約を実装する。現在の選択は RocksDB で、実行時のエンジン選択オプションは未提供。セッションは読み書き可能なストアを受け取り、SQL の表には読み取りインターフェースを渡す。条件付き更新の原子性、キー順と範囲の両端を含むこと、トランザクションの所有権はこの境界の契約となる。flush と compaction は RocksDB が管理する。

Calcite の SELECT は実行開始から結果の読み出し完了まで、ストレージの `consistentRead` 内で同じ状態を読む。RocksDB 実装はこの間ストアのロックを保持し、並行する他の接続の読み書きは待機する。専用の上位 N 件検索は1回の `orderedScan` 内で完結する。

SQL の接続・バインド・結果変換は `sql` モジュールの `SqlSession` が担当する。クライアント接続ごとにそのインスタンスを持ち、JDBC 接続は初回の JDBC クエリで開く。

## SQL テーブルの保存と複製

| 操作 | 単一ノード | 単一 Raft グループ |
| --- | --- | --- |
| CREATE TABLE・INSERT | SQL モジュールが定義と主キーを検査する。明示的な取引では SQL レコードと KV の変更を同じ WriteBatch で確定する | 文ごとに1件のログを複製する。各メンバーがログ順に検査し、SQL レコード・要求 ID の結果・適用位置を一緒に保存する |
| SELECT | 読み取り時点のカタログを Calcite に登録し、同じストアから行を読む | 整合性モードで決めた読み取り位置に従い、対象メンバーでカタログと行を読む |

ユーザーテーブルでは主キーの等価条件も現在はテーブル走査で評価する。組み込みテーブル `KV` ではキーの等価条件をストレージの get に渡せる。[レコードの保存形式](storage.md#sql-テーブルと-column-family) · [WHERE の実行経路](reads.md)
