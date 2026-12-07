# 単一ノードの利用ガイド

JDK 25 を用意し、リポジトリのルートで `./gradlew :cli:installDist` を実行します。以下のシェル例は同じディレクトリから実行してください。

## Python

Python 3.9 以降の環境で次を実行します。`KOTOY_BIN` に絶対パスを設定すると、別のディレクトリからも CLI を起動できます。

```sh
python3 -m pip install -e ./python
export KOTOY_BIN="$PWD/cli/build/install/kotoy/bin/kotoy"
```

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

## SQL テーブルを定義する

次の SQL を1文ずつ実行します。Python と Kotlin のクライアントでは各文を `query` に渡せます。

```sql
CREATE TABLE tasks (id BIGINT PRIMARY KEY, title VARCHAR, priority INTEGER)
INSERT INTO tasks (id, title, priority) VALUES (1, 'レビュー', 2)
SELECT title FROM tasks WHERE priority = 2
```

列の型は `VARCHAR`、`INTEGER`、`BIGINT` です。1列に `PRIMARY KEY` を指定します。重複キーはエラーになり、主キー以外の省略列は NULL になります。定義と行は同じ RocksDB に永続化され、単一ノードでは KV の変更と同じトランザクションで commit・rollback できます。KV API で操作するキー空間は組み込みテーブル `KV` に対応します。

ユーザーテーブルの書き込みは単一行の INSERT に対応します。ALTER、DROP、セカンダリインデックスとユーザーテーブルの UPDATE・DELETE は未対応です。

## 複数クライアントで共有する

DB のあるマシンでサーバーを起動します。ポート `0` を指定すると OS が空きポートを選び、起動時に実際のポート番号を JSON で表示します。

```sh
./cli/build/install/kotoy/bin/kotoy ./db serve 8765
```

サーバーを起動したまま、別の端末で次の Python コードを実行します。Kotlin からも同じポートに接続できます。[Kotlin の接続例](kotlin-client.md#接続して書き込む)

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
