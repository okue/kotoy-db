# topology.json

アカウントの設定ファイルです。メンバー・ゲートウェイ・コンソールの全プロセスが同じファイルを読みます。`kotoy start` と `LocalAccount` が `<データディレクトリ>/topology.json` に書き出します。

```json
{
  "writeRegion": "tokyo",
  "regions": ["tokyo", "osaka"],
  "consistency": "session",
  "boundedStaleness": {"versions": 100, "seconds": 5},
  "throttleTimeoutMs": 10000,
  "strongTimeoutMs": 10000,
  "simulatedRttMs": {"tokyo/osaka": 10},
  "containers": {"orders": {"partitionKey": "/customerId"}},
  "partitions": [
    {"tokyo": {"group": "<UUID>", "ports": [7101, 7102, 7103]},
     "osaka": {"group": "<UUID>", "ports": [7201, 7202, 7203]}},
    {"writeRegion": "osaka",
     "tokyo": {"group": "<UUID>", "ports": [7111, 7112, 7113]},
     "osaka": {"group": "<UUID>", "ports": [7211, 7212, 7213]}}
  ]
}
```

## 項目

| キー | 既定値 | `kotoy start` のオプション・`LocalAccount` の引数 | 意味 |
| --- | --- | --- | --- |
| `regions` | 必須 | `--regions`・`regions` | リージョン名の並び。重複不可 |
| `writeRegion` | `regions` の先頭 | `write_region` | パーティションに `writeRegion` がないときの書き込みリージョン |
| `consistency` | `session` | `--consistency`・`consistency` | アカウントの整合性レベル。`strong`、`bounded`、`session`、`prefix`、`eventual` |
| `boundedStaleness` | `{"versions": 100, "seconds": 5}` | `bounded_staleness=(K, T)` | Bounded staleness の上限。どちらも正の値 |
| `throttleTimeoutMs` | `10000` | `throttle_timeout_ms` | Bounded で拒否された書き込みを、ゲートウェイが 20 ms 間隔で再試行し続ける時間 |
| `strongTimeoutMs` | `10000` | `strong_timeout_ms` | Strong の書き込み・読み取りが、全リージョンへの到達を待つ時間 |
| `replicationPollMs` | `10` | — | 取り込むものがなかったとき、レプリケーターが次の問い合わせまで空ける時間 |
| `simulatedRttMs` | なし | `--rtt`・`rtt_ms` | リージョン間の擬似 RTT（ミリ秒）。キーは `tokyo/osaka` の形で、向きは問わない |
| `containers` | 必須 | `containers`（`kotoy start` は `orders` → `/customerId`） | コンテナー名 → `{"partitionKey": "/path"}`。1つ以上 |
| `partitions` | 必須 | `--partitions`・`--members`・`partitions`（数）・`members` | 物理パーティションごとに、リージョン名 → `{"group": UUID, "ports": [...]}` |
| `partitions[i].writeRegion` | 上の `writeRegion` | `--write-regions`・`write_regions` | そのパーティションの書き込みを確定するリージョン。上の例では p0 が tokyo、p1 が osaka |

## 検証される条件

読み込むときに次を確かめ、満たさなければ起動しません。

- **リージョン:** 1つ以上で重複がない。`writeRegion` と各パーティションの `writeRegion` は `regions` に含まれる。
- **パーティション:** 1つ以上。各パーティションが全リージョンのグループを持つ。
- **グループ:** UUID が互いに異なる。ポートの数（メンバー数）は全グループで同じで、1 か 3。ポートは全体で重複しない。
- **コンテナー:** 名前は空でなく、`\u0000` と `￿` を含まない。パーティションキーのパスは `/` で始まる（`/address/city` のような入れ子も可）。
- **RTT:** キーの両端が `regions` に含まれ、値は0以上の整数。

## 作成後に変えられるもの

| 項目 | 変更 |
| --- | --- |
| `consistency`、`boundedStaleness`、各タイムアウト、`simulatedRttMs` | 全プロセスを同じファイルで起動し直せば変えられる |
| `regions`、`writeRegion`（パーティションごとのものも）、`partitions`、`containers`、メンバー数 | 変えられない。新しいディレクトリで作り直す |

`LocalAccount.topology(name, **changes)` は、項目を変えたファイルを別名で書き出します。たとえば `account.topology("bounded.json", consistency="bounded")` を `Client` に渡すと、ゲートウェイだけ別の設定で動かせます。
