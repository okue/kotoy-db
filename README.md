# kotoy-db

Kotlin/JVM 製のキーバリューデータベース。文字列のキーと値を RocksDB に保存し、同じデータを KVS と SQL から扱えます。

## 利用形態

| Python クライアント | 配置 | 読み取り | 書き込み・取引 |
| --- | --- | --- | --- |
| `KotoyDB` | 単一ノード。標準入出力またはローカル TCP | get、scan、SQL SELECT | KVS と SQL DML を同じ Serializable 取引で使用可能 |
| `ClusterDB` | 固定3メンバーの Raft グループ | get、SQL SELECT。Strong・Session・Eventual を選択可能 | KVS の複数キー取引。要求 UUID で結果を照会可能 |
| `RangeDB` | 複数の Raft グループにキー範囲を配置 | Strong の get、範囲をまたぐ scan と SQL SELECT | 範囲分割、グループをまたぐ Serializable な KVS 取引 |

以下は単一ノードの使い方です。分散構成は現在、同一ホストのループバックで動作します。グループの起動方法と Python の利用例は構成別の手順にあります。[単一グループ](docs/design.md#固定3ノードの起動と状態確認) · [複数グループ](docs/ranges.md)

## ビルドと実行

JDK 25とPython 3.9以降を使用します。

```sh
./gradlew check :cli:installDist
kotoy=./cli/build/install/kotoy/bin/kotoy
"$kotoy" ./db put job/42 queued
"$kotoy" ./db get job/42
"$kotoy" ./db sql "SELECT k, v FROM kv WHERE k = 'job/42'"
"$kotoy" ./db delete job/42
```

## Python

`python3 -m pip install -e ./python` でインストールできます。ソースツリー外で使うときはCLIの場所を環境変数 `KOTOY_BIN` で指定します。

```python
from kotoydb import KotoyDB

with KotoyDB("./db") as db:
    db.put("user/42", "田中")
    print(db.get("user/42"))
    print(db.scan("user/40", "user/49"))
    print(db.query("SELECT v FROM kv WHERE k = ?", ["user/42"])["rows"])
```

キーは大文字小文字を区別し、KotlinのString順で比較します。範囲検索は両端を含みます。値がない場合のgetはNone、空文字列は有効な値です。キーはUTF-8で64 KiB、値は16 MiBまでです。構造化した値はアプリ側でJSONなどにシリアライズできます。

時刻または通番を固定幅でキーに含めると、キーの降順が新しい順になります。ある系列の直近10件を読む例です。

```python
with KotoyDB("./db") as db:
    recent = db.query(
        "SELECT k, v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k DESC LIMIT 10",
        ["run/00000000", "run/99999999"],
    )["rows"]
```

## 複数クライアントで共有する

DB のあるマシンでサーバーを起動します。ポート `0` を指定すると OS が空きポートを選び、起動時に実際のポート番号を JSON で表示します。

```sh
./cli/build/install/kotoy/bin/kotoy ./db serve 8765
```

各 Python プロセスから同じポートに接続します。

```python
from kotoydb import KotoyDB

with KotoyDB.connect(8765) as db:
    db.put("job/42", "done")
```

接続先は同じホストの `127.0.0.1` です。認証機能はなく、このポートに接続できるローカルプロセスは読み書きできます。サーバーが DB ディレクトリを占有し、各接続に独立したセッションを割り当てます。明示的なトランザクションの間、他の接続のストレージ操作は待機します。コミット前に切断すると、その接続の変更は破棄されます。

## SQL からの書き込み

`KV` の1行を次の形式で変更できます。文字列リテラルと Python の位置パラメータ（`?`）を使えます。

```sql
INSERT INTO kv (k, v) VALUES ('job/42', 'queued')
UPDATE kv SET v = 'done' WHERE k = 'job/42'
DELETE FROM kv WHERE k = 'job/42'
```

各文の結果は `ROWCOUNT` 列の1行です。INSERT はキー重複でエラー、UPDATE と DELETE は対象がなければ 0 を返します。Python の `db.transaction()` 内では SQL と KVS の変更をまとめてコミット・ロールバックできます。

## 単一ノードの永続化

1プロセスが DB ディレクトリを占有します。自動コミットの put・delete と明示的な取引の commit は WAL 同期後に成功を返します。新規 DB は空のディレクトリに作成し、その下の `kotoy-rocks-v1/` に保存します。

## トランザクション

```python
with KotoyDB("./db") as db:
    with db.transaction():
        db.put("job/42", "done")
        db.delete("queue/42")
        rows = db.query("SELECT v FROM kv WHERE k = ?", ["job/42"])
```

正常終了時は全変更をまとめてコミットし、例外終了時は破棄します。取引の保留データは合計64 MiBまでで、超過する更新はその場でエラーになります。Python で要求送信中や応答待ちに割り込みが発生した場合は、新しい接続を開いてください。コミットの応答を受け取る前に切断された場合は、再接続後にデータを確認してください。SQLは取引内の未コミット変更も参照できます。分離レベルはSerializableで、長い取引は同じストアの他スレッドの操作を待たせます。

## チェックポイントと復元

サーバーとクライアントを閉じ、DB ディレクトリを解放してから実行します。保存先には既存の親ディレクトリの下で、元 DB の外にある未使用のパスを指定します。

```sh
./cli/build/install/kotoy/bin/kotoy ./db checkpoint ./db-checkpoint
./cli/build/install/kotoy/bin/kotoy ./db-checkpoint get job/42
```

チェックポイントは独立して開ける DB です。別の場所で復元するには、閉じたチェックポイントのディレクトリ全体をコピーし、コピー先を DB として開きます。同一ディスク上のコピーで媒体障害に備えることはできないため、バックアップは別媒体にも保存します。

[モジュール構成と設計](docs/design.md#モジュール構成) · [単一ノードのベンチマークと再測定手順](docs/performance.md) · [ロードマップと完了条件](docs/roadmap.md)
