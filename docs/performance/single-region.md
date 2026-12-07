# 1リージョンの測定結果

1つのクライアントから要求を1件ずつ送り、呼び出し元で往復時間を測りました。standalone（1メンバー）と single region（3メンバー）を、同じスクリプトで比べます。

## 測り方

```sh
./gradlew :server:installDist
PYTHONPATH=python python3 benchmarks/single_region.py --operations 200 --items 2000
```

- **構成:** 1リージョン・1物理パーティション。ループバックで動かし、擬似 RTT はない。整合性レベルは既定の Session。
- **データ:** 2,000件の注文を50個の論理パーティション（`customerId`）に分けて投入する。
- **測定:** 操作ごとに20回のウォームアップの後、200回を測る。時間には Python の `Client`、ゲートウェイ（`kotoy gateway` の子プロセス）、メンバーまでの往復が入る。
- **環境:** 2026-12-08、macOS 26.6.1、Apple M3 Pro、Temurin 25.0.5、Python 3.15.2、Ratis 3.3.1、RocksDB JNI 9.10.0。

| 操作 | 内容 |
| --- | --- |
| upsert | 新しいアイテムを1件書く |
| read_item | 存在するアイテムを id とパーティションキーで1件読む |
| query（1つの論理パーティション） | `SELECT VALUE COUNT(1) FROM c WHERE c.customerId = @pk`。対象は約40件 |
| query（全2,000件） | `SELECT VALUE COUNT(1) FROM c WHERE c.status = 'paid' AND c.total > 500`。全件を走査する |

## 結果

p50 / p95（ms）。

| 操作 | standalone（1メンバー） | single region（3メンバー） |
| --- | ---: | ---: |
| upsert | 10.16 / 12.99 | 20.37 / 24.90 |
| read_item | 1.18 / 2.26 | 2.46 / 6.49 |
| query（1つの論理パーティション） | 2.20 / 3.88 | 3.50 / 9.30 |
| query（全2,000件） | 5.25 / 8.12 | 6.85 / 14.56 |

測定中、同じマシンで他のアプリケーションが動いており、load average は 9〜12 だった。同じ条件で2回測ると、読み取りとクエリの p50 は最大で約2倍ずれた。upsert の p50 のずれは 2.5 ms 以内だった。読み取りの数値は桁の目安として扱う。

## 読み取り方

- **書き込み:** 成功応答までに、Raft ログと RocksDB の同期書き込みが終わっている（[書き込みの成功から SSTable ができるまで](../architecture/storage.md#書き込みの成功から-sstable-ができるまで)）。3メンバーでは、これに加えてフォロワーへの複製とフォロワーのログの同期書き込みを待つので、約2倍になる。
- **読み取り:** Session の読み取りはログに載らず、メンバーの適用済み状態を返す。書き込みのような同期書き込みはない。
- **クエリ:** インデックスがないので、全件のクエリは対象のアイテム数に比例して遅くなる（[クエリの実行](../architecture/query.md)）。
