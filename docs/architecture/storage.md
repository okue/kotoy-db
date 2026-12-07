# ストレージとクラッシュ復旧

## 単一ノードの保存形式

CLI、Python、サーバーは RocksDB を使う。DB ディレクトリ直下の `kotoy-rocks-v1/` が kotoy のキーエンコードを識別し、その内部のファイルは RocksDB が管理する。新規作成には空のディレクトリを指定する。既存 DB を開くときは RocksDB の CURRENT を確認する。

## SQL テーブルと column family

Column family は、1つの RocksDB 内でキー空間を分ける単位。kotoy-db の KV API は `default` を読み書きし、SQL からは同じデータが組み込みテーブル `KV` に見える。`CREATE TABLE` で定義した全テーブルは、構成ごとに次の保存先を共有する。

| 構成 | KV API と組み込みテーブル `KV` | ユーザー定義テーブルの定義と行 |
| --- | --- | --- |
| 単一ノード | `default` | `kotoy-sql-v1`。最初の SQL レコードを永続化するときに作成する |
| 単一 Raft グループ | 各レプリカの `default` | 各レプリカの `kotoy-replication-v1`。SQL レコードのキーには識別バイト `0x03` を付ける |

既存の KV キーは引き続き `default` から読める。単一ノードで `kotoy-sql-v1` が作成された DB を開くには、この column family に対応したバイナリが必要になる。

たとえば次の2文を実行すると、テーブル定義が1件、行が1件できる。

```sql
CREATE TABLE tasks (id BIGINT PRIMARY KEY, title VARCHAR);
INSERT INTO tasks VALUES (1, '設計レビュー');
```

| レコード | 内部キー（文字列部分） | 保存する値 |
| --- | --- | --- |
| テーブル定義 | `schema/TASKS` | `ID BIGINT PRIMARY KEY,TITLE VARCHAR` |
| 主キーが 1 の行 | `rows/TASKS/1` | `[1,"設計レビュー"]` |

キーの文字列部分は BOM なし UTF-16BE、値は UTF-8 で保存する。行の値は列の定義順に並べた JSON 配列。別のテーブル `users` にも主キー `1` があれば、その行のキーは `rows/USERS/1` になる。KV API で `rows/TASKS/1` を指定した場合は、`default` 内の同名キーを参照する。[テーブルと行のエンコード](../../sql/src/main/kotlin/kotoy/sql/TableCatalog.kt)

主キーへの INSERT は内部キーの存在を調べて重複を検出する。現在のユーザー定義テーブルに対する SELECT は、`WHERE id = 1` を指定した場合も `rows/TASKS/` の行を走査し、Calcite が条件を評価する。[SQL の読み取り最適化](reads.md)

## 読み書きと復旧

入力は有効な UTF-8 でキー64 KiB、値16 MiBまで。範囲検索の両端にも同じキー上限を適用する。値は UTF-8、キーは BOM なし UTF-16BE で保存する。RocksDB の符号なしバイト順が JVM の文字列順と一致するため、get は直接 lookup、両端を含む scan は下限から seek して上限まで走査する。scan の結果は現在メモリに展開する。WAL、flush、SSTable、compaction と再オープン時の復旧は RocksDB が担当する。

## put の成功から SSTable ができるまで

![同期 WAL と memtable への書き込み、成功応答、SSTable への flush の順序](write-path.svg)

たとえば `job/42` の状態を更新した直後にプロセスが停止しても、kotoy は成功応答までに同期 WAL への書き込みを終えている。まだ SSTable に flush されていない確定更新は、RocksDB が再オープン時に WAL から復元する。一方、取引中の変更は commit まで JVM のメモリにあるため、プロセスとともに失われる。成功応答の条件に SSTable の作成完了は含まれない。

RocksDB はメモリ内の書き込みを memtable に集め、flush でソート済みの不変ファイルにする。compaction は複数の SSTable を読み直して新しいファイルを作る。同一キーの過去の版や削除記録は、安全に捨てられる段階で整理される。kotoy は WAL・SST のバイナリ形式、memtable の切り替え、compaction の世代管理を RocksDB に委ねている。起動コードには Bloom filter の明示設定がないため、kotoy の仕様としてフィルターの利用やヒット率は保証していない。[単一ノード実装](../../storage/src/main/kotlin/kotoy/storage/rocks/RocksStore.kt) · [compaction と書き込み遅延の観測](../performance/single-node.md)

## 分散メンバーに残る状態

| 保存先 | 中身 | 障害復旧での用途 |
| --- | --- | --- |
| メンバーの Ratis ログ | グループの順序付きコマンド | どの操作をどの順で適用するかを再現する |
| レプリカの既定 column family | ClusterDB のキーと値 | 単一グループの get・SELECT が読む |
| `kotoy-replication-v1` column family | 適用位置、要求 UUID の応答、単一グループの SQL 定義・行、RangeDB の内部レコードと行 | 二重適用の防止、結果照会、範囲取引の再開に使う |

たとえば適用位置 42 の更新では、行の変更と位置 42 を同じ同期 WriteBatch に入れる。クラッシュ後に「位置は 42 なのに行は 41 のまま」という状態を作らないためである。RangeDB のレコードには専用の先頭バイトを付けるので、同じメンバーでも ClusterDB の SQL に内部カタログや範囲データが現れない。[レプリカの保存処理](../../storage/src/main/kotlin/kotoy/storage/rocks/RocksReplica.kt) · [強制停止テスト](../../storage/src/test/kotlin/kotoy/storage/rocks/RocksReplicaTest.kt)
