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

## 利用形態

| Python クライアント | 配置 | 読み取り | 書き込み・取引 |
| --- | --- | --- | --- |
| `KotoyDB` | 単一ノード。標準入出力またはローカル TCP | get、scan、SQL SELECT | KVS と SQL DML を同じ Serializable 取引で使用可能 |
| `ClusterDB` | 固定3メンバーの Raft グループ | get、SQL SELECT。Strong・Session・Eventual を選択可能 | KVS の複数キー取引。要求 UUID で結果を照会可能 |
| `RangeDB` | 複数の Raft グループにキー範囲を配置 | Strong の get、範囲をまたぐ scan と SQL SELECT | 範囲分割、グループをまたぐ Serializable な KVS 取引 |

分散構成は同一ホストのループバックで検証しています。`ClusterDB` と `RangeDB` は別の名前空間を使います。同じグループを指定しても、片方のクライアントで作った行はもう片方から見えません。

## ガイド

- [単一ノード](docs/single-node.md) — Python の導入、KVS と SQL の併用、複数接続、バックアップと復元
- [Raft グループ](docs/cluster.md) — 3メンバーの起動、読み取り整合性、更新の再送
- [範囲分割](docs/ranges.md) — 2グループの構成、範囲をまたぐ取引、停止後の復旧
- [設計](docs/design.md) — モジュール境界、キー形式、SQL pushdown、複製ログ
- [性能測定](docs/performance.md) — 単一ノードの測定条件と再現手順
- [ロードマップ](docs/roadmap.md) — 実装済みの機能と今後の検証項目

## 開発時の検証

JDK 25 と Python 3.9 以降を用意して `./gradlew check` を実行します。JVM のテストと Python クライアントの統合テストが走ります。分散テストはローカルに複数の JVM を起動し、ループバックの TCP ポートを使用します。
