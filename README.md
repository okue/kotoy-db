# kotoy-db

Kotlin/JVM製の組み込みキーバリューデータベース。RocksDB に保存したUTF-8文字列のキーと値を、CLI・Python・SQLから扱えます。

## 現在できること

1つの DB ディレクトリを1プロセスが開き、KVS と SQL が同じデータを読み書きします。

| 用途 | 利用できる機能と範囲 |
| --- | --- |
| キーバリュー操作 | UTF-8 文字列の `get`・`put`・`delete` と、両端を含むキー範囲の `scan` |
| SQL | `KV(K, V)` 表の SELECT、単一行 INSERT、キー指定 UPDATE・DELETE。キー等価検索と、対応するキー順の上位 N 件検索をストレージへ渡します。 |
| 取引 | Python の同じ取引で KVS と SQL を併用できます。明示的な取引は Serializable で、コミット前に切断するとロールバックします。 |
| 複数接続 | 同一マシンの複数クライアントが TCP で共有できます。長い取引の間は他のストレージ操作が待機します。 |
| 永続化・復元 | RocksDB の同期 WAL と原子的な更新バッチを使用し、停止中の DB はチェックポイントから復元できます。 |

KVS・SQL は単一ノードで利用できます。固定3ノードの分散 KVS では、Python から複数キーの取引、Strong・Session・Eventual の get と SQL SELECT を利用できます。[Python の分散セッション](docs/design.md#分散-python-セッション) · [分散 KVS の操作](docs/design.md#分散-kvs-の操作) · [Raft の起動と状態確認](docs/design.md#固定3ノードの起動と状態確認) · [現行設計](docs/design.md) · [単一ノードの実測](docs/performance.md) · [実装ステップ](docs/roadmap.md)

複数の Raft グループを使う場合は `RangeDB` でキー範囲を分割できます。範囲をまたぐ scan・SQL SELECT・Serializable な複数キー取引に対応します。[起動例と復旧の仕組み](docs/ranges.md)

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

## 構成と保証

- `storage` が RocksJava を通して RocksDB を開き、KVS とトランザクションを提供します。
- `sql` がCalciteの表 `KV(K VARCHAR, V VARCHAR)` を公開し、キー条件をストレージに渡します。
- `cli` と `python` が同じストアの操作インターフェースを提供します。

1プロセスがDBディレクトリを占有します。自動コミットのputとdelete、および明示的な取引のcommitはWAL同期後に成功を返します。新規 DB は空のディレクトリに作成し、その下の `kotoy-rocks-v1/` に保存します。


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

[単一ノードのベンチマークと再測定手順](docs/performance.md)
