# topology.json

アカウントの構成です。Cosmos DB でいうアカウントのメタデータにあたります。`LocalAccount` は、新しいアカウントをこのファイルに書いてから `kotoy start` に渡します。

構成の正本は、コントロールプレーン（`kotoy control` か `kotoy start`）の Raft のログです。フェイルオーバーとメンバーの追加・削除は、コントロールプレーンのリーダーが新しい構成をログに書き、`version` を 1 増やします。各レプリカは、適用した構成を `<データディレクトリー>/topology.json` に書き出します。ほかのプロセスは、次のどちらかで変化を知ります。

- **ファイル:** パスを渡されたプロセスは、実行中もファイルを見張り、変わったら読み直します（100 ms に 1 回まで）。同じマシンのプロセスだけが使えます。
- **HTTP API:** コントロールプレーンの URL を渡されたプロセスは、`GET /api/topology` で同じ内容を読み、`version` が変わるのを long poll で待ちます。[ホストに置いて起動する](../guides/README.md)

```json
{
  "version": 7,
  "regions": ["tokyo", "osaka"],
  "consistency": "session",
  "boundedStaleness": {"versions": 100, "seconds": 5},
  "throttleTimeoutMs": 10000,
  "strongTimeoutMs": 10000,
  "feedRetention": 1000,
  "snapshotEntries": 10000,
  "automaticFailover": {"afterMs": 10000},
  "simulatedRttMs": {"tokyo/osaka": 10},
  "containers": {"orders": {"partitionKey": "/customerId", "indexes": ["/status", "/total"]}},
  "nextMember": {"tokyo": 5},
  "control": {"1": {"site": "tokyo", "url": "http://ctl-tokyo:8080/"},
              "2": {"site": "osaka", "url": "http://ctl-osaka:8080/"},
              "3": {"site": "witness", "url": "http://ctl-witness:8080/"}},
  "partitions": [
    {"writeRegion": "tokyo", "epoch": 0,
     "tokyo": {"group": "<UUID>", "members": {"1": "10.0.0.1:7100", "2": "10.0.0.2:7100", "4": "10.0.0.4:7100"}},
     "osaka": {"group": "<UUID>", "members": {"1": "10.0.1.1:7100", "2": "10.0.1.2:7100", "3": "10.0.1.3:7100"}}},
    {"writeRegion": "osaka", "epoch": 2,
     "tokyo": {"group": "<UUID>", "members": {"1": "10.0.0.1:7101", "2": "10.0.0.2:7101", "4": "10.0.0.4:7101"}},
     "osaka": {"group": "<UUID>", "members": {"1": "10.0.1.1:7101", "2": "10.0.1.2:7101", "3": "10.0.1.3:7101"}}}
  ]
}
```

この例の tokyo は、n3 を外して n4 を加えた後です。1つのメンバー（たとえば tokyo の n1）は1台のホストで動き、全パーティションのグループにパーティションごとのポート（7100、7101）で入ります。

## 項目

| キー | 既定値 | `kotoy control`・`kotoy start` のオプション、`LocalAccount` の引数 | 意味 |
| --- | --- | --- | --- |
| `version` | `0` | — | コントロールプレーンが構成を変えるたびに 1 増える番号。HTTP API で変化を待つときに使う |
| `regions` | 必須 | `--hosts`（`kotoy start` は `--regions`）・`regions` | リージョン名の並び。重複不可 |
| `writeRegion` | `regions` の先頭 | `write_region` | パーティションに `writeRegion` がないときの書き込みリージョン |
| `consistency` | `session` | `--consistency`・`consistency` | アカウントの整合性レベル。`strong`、`bounded`、`session`、`prefix`、`eventual` |
| `boundedStaleness` | `{"versions": 100, "seconds": 5}` | `bounded_staleness=(K, T)` | Bounded staleness の上限。どちらも正の値 |
| `throttleTimeoutMs` | `10000` | `throttle_timeout_ms` | Bounded で拒否された書き込みを、ドライバーが 20 ms 間隔で再試行し続ける時間 |
| `strongTimeoutMs` | `10000` | `strong_timeout_ms` | Strong の書き込み・読み取りが、全リージョンへの到達を待つ時間 |
| `replicationPollMs` | `10` | — | 取り込むものがなかったとき、レプリケーターが次の問い合わせまで空ける時間 |
| `feedRetention` | `1000` | `feed_retention` | change feed に残す件数。全リージョンが取り込み、かつ最新からこの件数より古いエントリーを消す |
| `snapshotEntries` | `10000` | `snapshot_entries` | Raft ログがこの件数たまるごとにスナップショットを作り、それより前のログを消す |
| `automaticFailover.afterMs` | なし（自動フェイルオーバーしない） | `--auto-failover`（秒）・`auto_failover`（秒） | コントロールプレーンから書き込みリージョンのリーダーが見えない状態（停止や分断）がこの時間続くと、書き込みを別のリージョンへ移す。1000 以上。multi region では、書き込みリージョンがこの半分の長さのリースを借りて書き込む（[書き込みのリース](../architecture/multi-region.md#書き込みのリース)） |
| `simulatedRttMs` | なし | `--rtt`・`rtt_ms` | リージョン間の擬似 RTT（ミリ秒）。キーは `tokyo/osaka` の形で、向きは問わない |
| `containers` | 必須 | `containers`（CLI で作ると `orders` → `/customerId`） | コンテナー名 → `{"partitionKey": "/path", "indexes": ["/path", ...]}`。1つ以上 |
| `containers.*.indexes` | なし | `--indexes`・`containers` の値 | セカンダリーインデックスを作るパス。[クエリの仕組み](../architecture/query.md#セカンダリーインデックス) |
| `partitions` | 必須 | `--partitions`・`--members`・`--hosts`・`partitions`（数）・`members` | 物理パーティションごとに、リージョン名 → `{"group": UUID, "members": {メンバー番号: "ホスト:ポート"}}`。IPv6 は `"[::1]:7100"` の形 |
| `partitions[i].writeRegion` | 上の `writeRegion` | `--write-regions`・`write_regions` | そのパーティションの書き込みを確定するリージョン。フェイルオーバーで書き換わる |
| `partitions[i].epoch` | `0` | — | 書き込みリージョンが変わるたびに 1 増える番号。フェイルオーバーで書き換わる |
| `nextMember` | 各リージョンの最大の番号 + 1 | — | リージョンごとに、次に追加するメンバーの番号の下限。メンバーを足したり外したりすると書き換わる |
| `control` | なし | `kotoy control --peers`・`--site` | コントロールプレーンのレプリカの番号 → `{"site", "url"}`。各レプリカが起動時に自分を登録する。メンバーとドライバーは、渡された URL のレプリカが答えないとき、ここに書かれたほかのレプリカに問い合わせる |

メンバー番号はリージョンごとに自由です。追加すると、それまでに使ったどの番号より大きい番号が使われます。外した番号は再利用しません（上の例の tokyo の n3）。

## 検証される条件

読み込むときに次を確かめ、満たさなければ起動しません。

- **リージョン:** 1つ以上で重複がない。`writeRegion` と各パーティションの `writeRegion` は `regions` に含まれる。
- **パーティション:** 1つ以上。各パーティションが全リージョンのグループを持つ。
- **グループ:** UUID が互いに異なる。同じリージョンのグループは全パーティションで同じメンバー番号を持つ（1 つのメンバープロセスが全パーティションを受け持つため）。メンバー数はリージョンごとに違ってよい。
- **アドレス:** `ホスト:ポート` の形で、ポートは 1〜65535。全体で重複しない。1つのメンバーは、全パーティションで同じホストを使う。
- **epoch:** 0 以上。
- **コンテナー:** 名前は空でなく、`\u0000` と `\uffff` を含まない。パーティションキーとインデックスのパスは `/` で始まる（`/address/city` のような入れ子も可）。インデックスのパスは重複しない。
- **RTT:** キーの両端が `regions` に含まれ、値は0以上の整数。
- **メンバー番号とレプリカ番号:** メンバー番号と `control` の番号は1以上。`nextMember` のキーは `regions` に含まれる。
- **設定値:** `consistency` は5つのレベルのどれか。`version` は0以上。`boundedStaleness` は `versions` が1以上で `seconds` が正。`feedRetention` は0以上、`snapshotEntries` は1以上。`automaticFailover.afterMs` は 1000 以上。

## 作成後に変えられるもの

| 項目 | 変更 |
| --- | --- |
| `partitions[i].writeRegion`、`partitions[i].epoch` | コンソールの「フェイルオーバー」、`POST /api/failover`、`LocalAccount.failover()`。自動フェイルオーバーも書き換える。手で書き換えない |
| `partitions[*].<region>.members`、`nextMember` | コンソールの「メンバーを追加」「交換」「外す」、`POST /api/members`、`add_member()` など。手で書き換えない。メンバーのアドレス（ホストとポート）は変えられない |
| `consistency`、`boundedStaleness`、各タイムアウト、`replicationPollMs`、`simulatedRttMs`、`feedRetention`、`snapshotEntries`、`automaticFailover` | コントロールプレーンを止めて `topology.json` を書き換え、起動し直すと、その変更をログに書く。そのあと全プロセスを起動し直す |
| `containers` の `indexes` | 同じ手順で変える。全メンバーを起動し直すと、起動時にインデックスを作り直す |
| `regions`、`partitions` の数、`containers` の追加・削除・パーティションキー | 変えられない。新しいディレクトリーで作り直す |

- **反映の条件:** 開き直すときに、ファイルの `version` がログの最新の構成と同じなら、違う項目を書き換えとみなします。`version` が違うファイルは、そのレプリカがまだ適用していなかった変更より前に書いたものなので、無視して上書きします。上の表の設定以外が違うと、起動しません。
- **3レプリカのとき:** どれか1つのレプリカで、止めて書き換えて起動し直します。変更はログで全レプリカに届きます。
- **`control`:** 書き換えても反映されません。レプリカの番号・サイト・URL は、各レプリカが登録します。

`LocalAccount.topology(name, **changes)` は、項目を変えたファイルを別名で書き出します。たとえば `account.topology("bounded.json", consistency="bounded")` を `Client` に渡すと、ドライバーだけ別の設定で動かせます。
