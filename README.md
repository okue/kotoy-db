# kotoy-db

kotoy-db は Kotlin/JVM 製の順序付きキーバリューデータベースです。文字列を RocksDB に保存し、同じデータをキーで取得したり、Apache Calcite の SQL で検索したりできます。単一ノードのほか、Raft による複製とキー範囲の分割に対応しています。

## クイックスタート

JDK 25 を用意し、リポジトリのルートで実行します。次の例ではカレントディレクトリに `db` を作成し、CLI で書いた値を SQL で読みます。

```sh
./gradlew :cli:installDist
kotoy=./cli/build/install/kotoy/bin/kotoy
"$kotoy" ./db put job/42 queued
"$kotoy" ./db sql "SELECT v FROM kv WHERE k = 'job/42'"
```

SQL の結果

```json
{"columns":["V"],"rows":[["queued"]]}
```

ブラウザーから作成・編集・削除を試せる[チケットボードのデモ](examples/ticket-board/README.md)では、本文と状態別索引を同じトランザクションで更新します。

## 利用形態

| 配置 | クライアント | 読み取り | 書き込み・取引 |
| --- | --- | --- | --- |
| 単一ノード | [Python の KotoyDB](docs/guides/single-node.md)、[Kotlin の KotoyClient](docs/guides/kotlin-client.md) | get、scan、SQL SELECT | KVS と SQL DML を同じ Serializable 取引で使用可能 |
| 固定3メンバーの Raft グループ | [Python の ClusterDB](docs/guides/cluster.md) | get、SQL SELECT。Strong・Session・Eventual を選択可能 | 複数キーの KVS 取引。要求 UUID で結果を照会可能 |
| 複数の Raft グループ | [Python の RangeDB](docs/guides/ranges.md) | Strong の get、範囲をまたぐ scan と SQL SELECT | キー範囲の分割、グループをまたぐ Serializable な KVS 取引 |

分散構成は同一ホストのループバックで検証しています。`ClusterDB` と `RangeDB` は別の名前空間を使います。同じグループを指定しても、片方のクライアントで作った行はもう片方から見えません。

## ガイド

[ドキュメント目次](docs/README.md)から、起動手順、障害時の復旧、アーキテクチャ図、性能測定に進めます。

## 開発時の検証

JDK 25 と Python 3.9 以降を用意して `./gradlew check` を実行します。JVM のテストと Python クライアントの統合テストが走ります。分散テストはローカルに複数の JVM を起動し、ループバックの TCP ポートを使用します。
