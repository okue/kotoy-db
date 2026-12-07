# ストレージとクラッシュ復旧

各メンバーは、Raft のログと RocksDB のレプリカを自分のディレクトリに持つ。どの構成でも保存形式は同じである。

## メンバーのディレクトリ

`kotoy node` は、受け持つ物理パーティションごとにサブディレクトリを作る。

```text
<DIRECTORY>/p0/kotoy-raft-v1   グループ ID・メンバー番号・ポート。開くときに topology と照合する
<DIRECTORY>/p0/log/            Ratis のログとスナップショット
<DIRECTORY>/p0/replica/        RocksDB のレプリカ
<DIRECTORY>/p0/replica-<UUID>/  スナップショットから復元したレプリカ。active-replica が使う方を指す
```

`LocalAccount` は `<データディレクトリ>/<リージョン>/n<メンバー>` を `DIRECTORY` として渡す。

## アイテムと記録の保存先

| 保存先 | 中身 | 障害復旧での用途 |
| --- | --- | --- |
| Ratis ログ | グループの順序付きコマンド（`doc_write` など） | どの操作をどの順で適用するかを再現する |
| RocksDB の既定 column family | アイテム。キーは `コンテナー \0 パーティションキー \0 id`、値は `_lsn`・`_ts` 付きの JSON | 読み取りとクエリが返す |
| `kotoy-replication-v1` column family | 適用位置、要求 UUID の受付記録（先頭バイト `0x01`）、パーティションの記録（`0x02`。`lsn`、`global`、`mode`、`feed/<LSN>`、`ack/<region>`） | 二重適用の防止、再送への応答、change feed の配信、遅れの判定 |

- **キーの並び:** キーは BOM なし UTF-16BE、値は UTF-8 で保存する。RocksDB の符号なしバイト順が JVM の文字列順と一致するので、同じ論理パーティションのアイテムは id 順に連続する。1件の読み取りは get 1回、論理パーティションの読み取りは前方一致の走査1回で済む。
- **クエリ:** コンテナー全体を検索するときは `コンテナー \0` から走査する。インデックスはない。[クエリの実行](query.md)
- **サイズの上限:** キーは 64 KiB、1つのバッチの文書は合計 256 KiB、Raft の1コマンドは 512 KiB まで。

たとえば LSN 42 の書き込みでは、アイテムの変更、`lsn` = 42、`feed/42`、受付記録、適用位置を同じ同期 WriteBatch に入れる。クラッシュ後に「適用位置は進んだのにアイテムは古い」「アイテムはあるのに feed にない」という状態を作らないためである。[レプリカの保存処理](../../storage/src/main/kotlin/kotoy/storage/RocksReplica.kt) · [強制停止テスト](../../storage/src/test/kotlin/kotoy/storage/RocksReplicaTest.kt)

## 書き込みの成功から SSTable ができるまで

![同期 WAL と memtable への書き込み、成功応答、SSTable への flush の順序](write-path.svg)

成功応答までに、2回の同期書き込みが終わっている。

1. **Raft ログ:** Ratis はログを flush するときに `FileChannel.force` でディスクへ書き出す。リーダーは過半数のログに載ったところで確定とみなす。
2. **RocksDB:** 確定したコマンドを適用するとき、WriteBatch を同期 WAL に書く。

直後にプロセスが止まっても、確定した書き込みは失われない。RocksDB にまだ届いていない分は、再起動時に Ratis がログから適用し直す。適用位置も同じバッチに入っているので、同じコマンドを二重に適用することはない。

RocksDB はメモリ内の書き込みを memtable に集め、flush でソート済みの不変ファイル（SSTable）にする。compaction は複数の SSTable を読み直して新しいファイルを作り、同じキーの古い版や削除記録を整理する。kotoy は WAL・SSTable の形式、compaction の世代管理、圧縮方式を RocksDB の既定に任せている。

## JSON を RocksDB に保存することの得失

| 観点 | 今の形式 | 影響 |
| --- | --- | --- |
| 論理パーティションの局所性 | 同じパーティションキーのアイテムが連続する | 1件の読み取り、パーティション内の読み取り、バッチの原子的な保存が安い |
| 更新 | 毎回アイテム全体を書き直す | 大きな文書ほど、compaction による書き直しの量が増える |
| 検索 | インデックスがなく、JSON テキストをパースして WHERE を評価する | 対象のアイテム数に比例して遅くなる |
| 表現 | JSON テキスト | フィールド名が毎回繰り返され、パースの CPU がかかる |

改善するなら、効果の大きい順に、セカンダリインデックス（`パス=値 → id` を別の column family に置き、アイテムと同じ WriteBatch で更新する）、バイナリ表現（Smile や CBOR）、大きな値を別ファイルに置く BlobDB が候補になる。
