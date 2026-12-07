# 利用ガイド（How to use）

## 最初のテーブルを作って読む

JDK 25 を用意し、リポジトリのルートで実行します。次の例は単一ノードの DB を新しい一時ディレクトリに作ります。

```sh
./gradlew :cli:installDist
kotoy=./cli/build/install/kotoy/bin/kotoy
db=$(mktemp -d)
"$kotoy" "$db" sql "CREATE TABLE tasks (id BIGINT PRIMARY KEY, title VARCHAR)"
"$kotoy" "$db" sql "INSERT INTO tasks VALUES (1, '設計レビュー')"
"$kotoy" "$db" sql "SELECT title FROM tasks WHERE id = 1"
```

最後の結果は `{"columns":["TITLE"],"rows":[["設計レビュー"]]}` です。同じディレクトリを指定すれば、次回の起動でもこの行を読めます。KV API のキーと値は組み込みテーブル `KV(K, V)` で参照できます。[Python で KV を読み書きする](single-node.md#python)

## 利用する構成を選ぶ

| やりたいこと | 手順 | 使える操作 |
| --- | --- | --- |
| 手元のアプリから保存・検索する | [単一ノードと Python](single-node.md) · [Kotlin クライアント](kotlin-client.md) | KV、SQL テーブル、明示的な取引。複数クライアントは TCP サーバーを共有 |
| ブラウザーで SQL を試して複製を見る | [Web コンソール](cluster.md#web-ui-で読み書きと複製を観察する) | テーブルの作成、INSERT、行のプレビュー、KV 操作、3メンバーの状態とログの表示 |
| 3メンバーの複製とリーダー交代を試す | [ClusterDB](cluster.md#固定3ノードの起動と状態確認) | KV 取引、ユーザーテーブルの CREATE・INSERT（各文で確定）、読み取り整合性の指定 |
| キー範囲を分割してグループ間で取引する | [RangeDB](ranges.md) | KV、範囲走査、組み込み KV の SELECT、分散取引。ユーザーテーブルの DDL は未対応 |

分散構成の手順は同一ホストのループバック環境向けです。ClusterDB と RangeDB はそれぞれ独立したデータを扱います。

## 障害時に確認すること

| 状況 | 確認手順 |
| --- | --- |
| 単一ノードのコミット中に切断された | 新しい接続で対象キーの値を確認します。[トランザクション](single-node.md#トランザクション) |
| 単一ノードのバックアップを開きたい | 保存したチェックポイントを別の DB ディレクトリとして開きます。[チェックポイントと復元](single-node.md#チェックポイントと復元) |
| Raft のリーダーが停止した | 残るメンバーの役割と任期を確認し、停止したメンバーを元の引数で起動します。[状態確認と再起動](cluster.md#固定3ノードの起動と状態確認) |
| 分散取引のコミット結果が分からない | 同じ論理 DB に再接続し、元の要求 UUID を `receipt` に渡します。[単一グループ](cluster.md#分散-python-セッション) · [複数グループ](ranges.md#範囲を分割して取引する) |
