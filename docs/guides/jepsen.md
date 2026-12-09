# Jepsen 風に整合性を検査する

[multi region のアカウント](README.md#構成を選ぶ)に対して、複数リージョンのクライアントから同時に読み書きします。その間にプロセスの停止などの障害を注入し、記録した履歴が整合性レベルの約束を守っているかを、実行後に検査します。考え方は [Jepsen](https://jepsen.io/) にならっています。これまでの検査結果は[リージョン間の複製と整合性](../architecture/multi-region.md#障害を注入した検査の結果)にあります。

## 実行する

```sh
./gradlew :server:installDist
PYTHONPATH=python python3 examples/jepsen.py --consistency strong --nemesis mixed --duration 30
```

tokyo（書き込み）・osaka・virginia の3リージョンを起動します。RTT は tokyo–osaka 10ms、tokyo–virginia 80ms、osaka–virginia 90ms（擬似）です。各リージョンのクライアントが、1つの論理パーティションにある数個のアイテムを読み書きします。検査に通れば終了コード 0、違反があれば 1 で終わります。

| オプション | 既定値 | 意味 |
| --- | --- | --- |
| `--consistency` | `strong` | アカウントの整合性レベル。検査もこのレベルの約束で行います |
| `--nemesis` | `mixed` | 注入する障害。`none`、`kill`、`pause`、`region`、`mixed`（ランダムに混ぜる） |
| `--interval` | `3` | 1つの障害を続ける秒数。障害の間も同じ秒数だけ空けます |
| `--duration` | `30` | クライアントが操作を続ける秒数 |
| `--clients` | `1` | リージョンごとのクライアント数 |
| `--bound` | `5` | Bounded staleness の K（版の数） |
| `--keys` | `4` | 読み書きするアイテムの数。すべて同じ論理パーティションに置きます |
| `--seed` | なし | 乱数の種。同じ値なら、同じ順に障害と操作を選びます |
| `--history` | なし | 履歴を JSON Lines で保存するファイル |
| `--compare` | なし | 同じ履歴を、他のレベルの約束でも検査します |

Python から直接使うこともできます。

```python
from kotoydb import LocalAccount
from kotoydb.jepsen import check, format_report, run

with LocalAccount("./jepsen-demo", regions=("tokyo", "osaka"), partitions=1, consistency="session") as account:
    history = run(account, duration=20, nemesis="kill")
print(format_report(check(history, "session")))
```

## 注入する障害

| 名前 | 内容 | 起こること |
| --- | --- | --- |
| `kill` | ランダムな1プロセスを強制終了し、`--interval` 秒後に再起動する | そのプロセスがリーダーなら、同じリージョンの残り2台で再選挙します |
| `pause` | ランダムな1プロセスを SIGSTOP で止め、SIGCONT で再開する | 応答しないだけで、プロセスは生きています。止まったリーダーは、再開後に自分が古いことに気づきます |
| `region` | どのパーティションの書き込みリージョンでもない1リージョンの全プロセスを停止する | Strong の書き込みは時間切れ、Bounded は K 回で拒否されます。そのリージョンのクライアントは読めません |

## 記録する履歴

各操作について、開始（`invoke`）と結果を記録します。

| 結果 | 意味 | 例 |
| --- | --- | --- |
| `ok` | 確かに起きた | 書き込みが LSN を返した |
| `fail` | 確かに起きていない | 書き込みリージョンが `throttled` で拒否した。読み取りが失敗した |
| `info` | 起きたかどうか分からない | Strong の書き込みが、全リージョンの ack を待つ間に時間切れになった（書き込み自体は確定している可能性がある） |

- **一意な値:** 書き込む値はすべて異なります（クライアント番号 × 100万 + 連番）。読んだ値から、どの書き込みかが分かります。
- **障害:** 障害の開始・終了も、同じ履歴に記録します。
- **終了時の読み取り:** 障害をすべて取り除いた後、全リージョンの全メンバー（3 × 3）が同じ LSN にそろうまで待ってから、それぞれの状態を読みます。

## 検査すること

| 検査 | 確認すること | 必須のレベル |
| --- | --- | --- |
| `valid` | 読んだ値は、失敗していない書き込みの値である。読み取りの終了後に始まった書き込みの値ではない | 全レベル |
| `prefix` | 読み取りが返した状態は、その LSN までの書き込みをすべて適用した状態と一致する | Consistent prefix 以上 |
| `linearizable` | 開始前に終わったどの操作（どのリージョンでも）よりも、古い LSN を返さない | Strong |
| `bounded` | 開始前に確定を返した最新の書き込みから、K 版より遅れていない | Bounded |
| `session` | 同じクライアントが書いた LSN・読んだ LSN より古い状態を返さない | Session、Strong |
| `monotonic` | 同じクライアントの読み取りが、前の読み取りより古くならない | Bounded、Session、Strong |
| `convergence` | 修復後に全メンバーが同じ状態になり、確定を返した書き込みが1件も欠けていない | 全レベル |

### 版の順序が分かっていると検査が簡単になる

Jepsen の線形化検査（Knossos など）は、操作の並べ方を探索する必要があります。操作が多いと、探索に時間がかかります。この実験では、すべてのアイテムを1つの論理パーティションに置きます。そのため、すべての書き込みに1本の列の LSN が振られ、書き込みの順序（版の順序）が最初から分かっています。読み取りも、どの LSN の状態を読んだかを返します。

各検査は、読み取りが返した LSN を使って「この読み取りの LSN は、先に終わった操作の LSN 以上か」のように比べるだけで済みます。Jepsen の Elle が、リストへの追記で版の順序を復元するのと同じ発想です。

- **結果が不明な書き込み（info）:** LSN が分からないまま扱います。どこかの読み取りがその値を返せば、そこで LSN が分かります。どの読み取りにも現れなかった書き込みは、`prefix` の検査から外します。現れていれば必ずその LSN で見えるはずなので、外しても誤検知は起きません。
- **時刻の比較:** すべてのプロセスが同じホストにあるので、操作の前後関係は、Python 側の単調時計で正しく比べられます。

## 結果を読む

最初に注入した障害の一覧、次に検査の表を出します。違反があれば、検査ごとに最大3件の例を続けて出します。

```text
consistency=session valid=True operations={'ok': 1358, 'info': 1}
| check | required | violations |
| --- | --- | ---: |
| valid | yes | 0 |
| prefix | yes | 0 |
| linearizable | no | 90 |
...
  linearizable: {"message": "stale read: an operation that finished earlier saw a later LSN", "process": 2, "region": "virginia", "lsn": 13, "finished_before": 16, ...}
```

- **`valid`:** `required` が `yes` の検査の違反が0件なら `True` です。
- **`operations`:** 操作の結果の件数です。`info` が多いときは、時間切れが多発しています。
- **`required` が `no` の違反:** そのレベルが約束していない振る舞いです。たとえば Session では、他のクライアントが書いた値を古く読むこと（`linearizable` の違反）は正常です。
- **違反の例:** `index` は履歴の何番目の記録か、`time` は開始からの秒数です。`--history` で保存した JSON Lines と突き合わせて、前後の操作と障害を確認できます。

## 制約

- **1つの論理パーティションだけを検査します。** パーティションをまたぐ操作は、Cosmos DB と同じくトランザクションの対象外です。
- **Bounded staleness の T（秒）は検査しません。** K（版の数）だけを検査します。
- **ネットワーク分断と時計のずれは注入しません。** 分断は `KOTOY_FAULTS` で注入できますが（[ネットワーク分断の注入](../reference/cli.md#ネットワーク分断の注入)）、この検査の障害には入れていません。書き込みリージョンを切り離したときの振る舞いは、[分断のテスト](../../python/test_partition.py)で確かめています。
- **フェイルオーバーは注入しません。** 書き込みリージョンの停止とフェイルオーバーで失われる書き込みの検査は、[ロードマップ](../roadmap.md#次にやること)にあります。
