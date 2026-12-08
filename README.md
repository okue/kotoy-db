# kotoy-db

kotoy-db は Kotlin/JVM 製の、Azure Cosmos DB 風のドキュメントデータベースです。分散データベースのしくみを手元で動かして学ぶために作っています。

パーティションキー付きの JSON ドキュメントを Raft グループで複製し、Cosmos DB 風の SQL で検索します。実装は1つで、設定ファイルのリージョン数とメンバー数で構成が決まります。

| 構成 | リージョン × メンバー | 書き込みの確定 | 用途 |
| --- | --- | --- | --- |
| standalone | 1 × 1 | 1台の Raft ログと RocksDB に同期書き込み | 手元で保存・検索する |
| single region | 1 × 3 | 3台の過半数（2台）に複製 | 複製とリーダー交代を試す |
| multi region | N × 3 | 書き込みリージョンで確定し、他のリージョンへ非同期に複製 | 整合性レベル（Strong〜Eventual）の違いを比べる |

## クイックスタート

JDK 25 と Python 3.9 以降を用意し、リポジトリのルートで実行します。

```sh
./gradlew :server:installDist
server/build/install/kotoy/bin/kotoy start ./data                    # standalone（1リージョン・1メンバー）
server/build/install/kotoy/bin/kotoy start ./multi --regions tokyo,osaka --members 3 --rtt tokyo/osaka=10
```

出力の `"console"` の URL をブラウザーで開き、データページの「サンプルを 20 件書き込む」でサンプルの注文を入れます。画面からメンバーを一時停止・停止して、リーダーの交代や複製の遅れを確かめられます。Ctrl+C で全部を止めます。

アプリからは、`kotoy start` が書いた `topology.json` を Python の `Client` に渡して読み書きします。

```python
from kotoydb import Client

with Client("./data/topology.json", "local") as client:
    orders = client.container("orders")          # パーティションキーは /customerId
    orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})
    print(orders.query_items("SELECT c.id, c.total FROM c WHERE c.total >= @min", parameters={"@min": 10}))
```

`PYTHONPATH=python` を付けて実行します。テストやスクリプトでは、起動から停止までを `LocalAccount` でコードに書けます。

## ドキュメント

- **[はじめに](docs/README.md):** 特徴と文書の地図
- **[基本の概念](docs/concepts.md):** パーティション、LSN、整合性レベル
- **[利用ガイド](docs/guides/README.md):** 構成の選び方、読み書き、SQL、Web コンソール
- **[リファレンス](docs/reference/cli.md):** コマンド、topology.json、ゲートウェイのプロトコル、Python API
- **[設計](docs/architecture/overview.md):** 保存形式・複製・整合性・クエリ実行のしくみ

### ドキュメントサイトを開く

ローカルで Zensical の検索付き文書サイトを開けます。リポジトリのルートで次を実行し、[ドキュメントサイト](http://127.0.0.1:50088/)を開きます。Markdown を編集すると、ブラウザーに反映されます。

```sh
uv venv --python 3.13 .local-data/zensical-venv
uv pip install --python .local-data/zensical-venv/bin/python -r tools/docs/requirements.txt
.local-data/zensical-venv/bin/python tools/docs/site.py serve -a 127.0.0.1:50088
```

静的サイトを作るには `.local-data/zensical-venv/bin/python tools/docs/site.py build` を実行します。出力先は `build/docs/` です。

## リポジトリの構成

```text
storage/     RocksDB のレプリカ（アイテム、適用位置、受付記録を1つの同期バッチで保存する）
sql/         Cosmos DB 風 SQL の構文解析と評価
server/      kotoy コマンド（start・node・gateway・console）と Raft グループ、ゲートウェイ、Web コンソール
python/      Python クライアント（kotoydb）と統合テスト
examples/    Jepsen 風の検査
benchmarks/  1リージョンと複数リージョンの測定
docs/        このリポジトリの文書
```

## 開発時の検証

`./gradlew check` を実行すると、JVM のテストと Python の統合テストが走ります。統合テストはローカルに複数の JVM を起動し、ループバックの TCP ポートを使います。
