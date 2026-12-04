# SQL の読み取り経路と最適化

## キー順の上位 N 件

`SELECT k, v FROM kv ORDER BY k [ASC|DESC] LIMIT n` は専用の範囲走査に変換する。オプションの範囲は文字列パラメータによる `WHERE k BETWEEN ? AND ?` または `WHERE k >= ? AND k <= ?` で、さらに `AND v = ?` を指定できる。他の式・投影・並び順は Calcite が処理する。

昇順は RocksDB の seek/next、降順は seekForPrev/prev を使用する。取引内の変更も同じ範囲・方向のイテレータで走査し、キーが重なれば取引側を採用する。削除を除外し、値の条件に合う行を n 件返した時点で停止する。条件が選択的な場合や多数の削除がある場合は、結果件数より多くのキーを調べる。返却する行だけを保持し、ロックを解放する前にイテレータを閉じる。

## WHERE はどこまで下りるか

| SQL の例 | 候補行を取る操作 | 読む量を決める条件 |
| --- | --- | --- |
| `SELECT v FROM kv WHERE k = ?` | Calcite の表アダプターが上下限の一致を検出して `get` | 対象は1キー。バインド値は実行ごとに取得 |
| `SELECT v FROM kv WHERE k > ? AND k <= ?` | 両端を含む `scan` | 下端の等値行も候補に含め、Calcite が厳密な不等号を再評価 |
| `SELECT k,v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k DESC LIMIT 10` | 専用経路で `orderedScan` | 単一ノードでは上限から逆方向に走査し、10件で停止 |
| `SELECT k FROM kv WHERE v = ?` | キー境界なしで走査し、値を評価 | 値のための二次索引は未実装 |

キーの順序がディスク上の順序と一致するので、WHERE のキー比較を RocksDB のシーク先に変換できる。取引中なら確定行と保留中の変更を同じ方向にマージする。上書きは新しい値を採用し、削除したキーは件数に数えない。SQL セッションは直近の PreparedStatement を再利用する。これは準備時間を削る最適化であり、各実行では最新のバインド値と、その文に許された読み取り状態を使う。[候補範囲の抽出](../../sql/src/main/kotlin/kotoy/sql/calcite/KeyValueTable.kt) · [専用経路の条件](../../sql/src/main/kotlin/kotoy/sql/OrderedKeyQuery.kt) · [SQL の境界テスト](../../sql/src/test/kotlin/kotoy/sql/calcite/KeyRangeTest.kt)

## 同じ LIMIT でも保存先で変わること

単一ノードの `RocksStore` は `orderedScan` を実装しており、該当行がそろうとイテレータを閉じる。分散の `RocksReplica` と RangeDB の SQL 用 reader は共通インターフェースの既定実装を使う。この場合は対象区間を取得してから方向・値条件・件数を適用する。SQL の末尾に LIMIT があっても、分散ストレージへのアクセスがその件数で打ち切られるとは限らない。[読み取りインターフェース](../../storage-api/src/main/kotlin/kotoy/storage/KeyValueStore.kt)

一方、RangeDB の自動コミットの KVS `scan(low, high, limit)` は、範囲順に最大32行ずつ読み、全体の残り件数を次のページに引き継ぐ。最終行を除外して次のページを開くため、ページ境界で同じキーを二度返さない。読み取り前後のカタログが異なる場合は結果を破棄してやり直す。取引内の scan は区間の変更も commit 時に検出するため、検証する区間とユーザーに返す件数を別に扱う。[範囲走査](../../raft/src/main/kotlin/kotoy/raft/range/RangeDatabase.kt) · [性能の実測](../performance/distributed.md)
