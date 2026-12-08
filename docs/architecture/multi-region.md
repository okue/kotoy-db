# リージョン間の複製と整合性

リージョン間でデータがどう流れるか、各整合性レベルの保証が何によって成り立つかを説明する。使い方は[整合性レベルを選ぶ](../guides/python.md#整合性レベルを選ぶ)、遅延は[複数リージョンの測定結果](../performance/multi-region.md)にある。

## 構成

アカウントは「物理パーティション × リージョン」の Raft グループで構成する。各グループは3メンバー（standalone では1リージョン・1メンバー）で、同じリージョンの中で過半数合意する。リージョンをまたぐ合意はしない。

```mermaid
flowchart LR
    subgraph p1["partition 1"]
        direction LR
        o1["osaka（writer）<br/>n1 n2 n3"]
        t1["tokyo<br/>n1 n2 n3"]
        v1["virginia<br/>n1 n2 n3"]
        o1 -- feed --> t1
        o1 -- feed --> v1
        t1 -. ack .-> o1
        v1 -. ack .-> o1
    end
    subgraph p0["partition 0"]
        direction LR
        t0["tokyo（writer）<br/>n1 n2 n3"]
        o0["osaka<br/>n1 n2 n3"]
        v0["virginia<br/>n1 n2 n3"]
        t0 -- feed --> o0
        t0 -- feed --> v0
        o0 -. ack .-> t0
        v0 -. ack .-> t0
    end
```

四角1つが1つの Raft グループ。複製はパーティションごとに独立している。書き込みリージョンはパーティションごとに `topology.json` で決める（この例では p0 が tokyo、p1 が osaka）。feed はそのパーティションの書き込みリージョン（`mode=writer`）から他リージョン（`mode=replica`）へ LSN 順に流れ、ack は逆向きに適用済みの LSN を返す。以下の「書き込みリージョン」は、そのパーティションの書き込みリージョンを指す。

- **プロセス:** `kotoy node` の1プロセスが、1つのリージョンメンバーとして全パーティションのグループに参加する。3リージョン・2パーティションなら9プロセス・18グループになる。
- **パーティションの決め方:** `SHA-256(container + "\0" + partitionKey)` の先頭32ビットを、パーティション数で等分した範囲に割り当てる。[Topology](../../server/src/main/kotlin/kotoy/topology/Topology.kt)
- **ゲートウェイ:** `kotoy gateway` の1プロセスが、1リージョンのクライアントセッションになる。書き込みは、アイテムが入るパーティションの書き込みリージョンへ送る。自リージョンが書き込みリージョンなら、リージョン間の往復はない。読み取り先は整合性レベルで決める。[Gateway](../../server/src/main/kotlin/kotoy/gateway/Gateway.kt)

## 1件の書き込みが全リージョンに届くまで

virginia のゲートウェイが Strong で書き込む場合の流れ。

```mermaid
sequenceDiagram
    participant G as gateway（virginia）
    participant T as tokyo グループ（writer）
    participant V as virginia グループ（replica）
    V->>T: doc_feed（after=41）
    Note over V: レプリケーター（リーダーだけ）が先に送り、<br/>新しい LSN が来るまで書き込みリージョンで待たせる
    G->>T: doc_write
    Note over T: LSN 42 を採番し、<br/>アイテム・lsn・feed/42 を保存
    T-->>G: ok（42）
    T-->>V: entries [42]
    Note over V: doc_replicate で確定し lsn = 42
    V->>T: doc_ack（virginia, 42）、別スレッドで送信
    G->>T: doc_status（min_global=42）
    Note over T: global = min（lsn, 各 ack）= 42
    T-->>G: global=42。Strong はここで完了
    T-->>V: global=42（global を待つ要求に応答）
```

1. **採番:** 書き込みリージョンの状態機械が、成功した書き込みに 1, 2, 3, … の LSN を振る。アイテム（`_lsn`・`_ts` 付き）、`lsn`、change feed のエントリー `feed/<LSN>` を同じ RocksDB バッチで保存する。失敗した書き込み（`conflict` など）は LSN を消費しない。
2. **取り込み:** 他リージョンでは、各グループのリーダーで動くレプリケーターが、書き込みリージョンのいずれかのメンバーから feed を読む。読んだ範囲を自グループの Raft で確定する。適用済みの LSN は読み飛ばし、欠番があれば拒否する。リーダーが交代しても、新しいリーダーは自分の `lsn` の続きから取り込む。[Replicator](../../server/src/main/kotlin/kotoy/node/Node.kt)
3. **ack:** レプリケーターは、確定した LSN を `doc_ack` で書き込みリージョンに知らせる。送信は1つずつで、応答を待つ間に進んだ分は次の ack にまとめる。書き込みリージョンはリージョンごとに最大値を `ack/<region>` に記録する。
4. **global LSN:** 書き込みリージョンは `global = min(自分の lsn, 全リージョンの ack)` を記録する。global 以下の LSN は、全リージョンが適用済みである。他リージョンは global を受け取り、自分の `lsn` を超えない範囲で記録する。
5. **single region:** `doc_write` は、アカウントの他のリージョンの一覧を毎回運ぶ。一覧が空なら、書き込みリージョンは採番と同じバッチで `global` も新しい LSN にする。ack を待つ相手がいないので、Strong の書き込みもリージョン内の確定だけで完了する。

### 待機する問い合わせ（long poll）

`doc_feed` と `doc_status` には `wait_ms`（最大1秒）を付けられる。条件を満たす変化がまだなければ、書き込みリージョンのメンバーは応答を保留し、後のログ適用で条件を満たした時点か、時間切れで応答する。保留はステートマシンが持ち、Ratis の stale read の応答（`CompletableFuture`）を後から完了させる。[PartitionStateMachine](../../server/src/main/kotlin/kotoy/partition/PartitionStateMachine.kt)

| 要求 | 応答する条件 | 使う側 |
| --- | --- | --- |
| `doc_feed(after, wait_ms)` | `lsn > after` | レプリケーターの取り込みスレッド |
| `doc_status(min_global, wait_ms)` | `global >= min_global` | レプリケーターの global スレッド、Strong を待つゲートウェイ |

- **pull でも push に近い遅延:** 要求が書き込みリージョンで先に待っているので、新しい書き込みは確定直後に片道の遅延で届く。周期的に問い合わせると、平均で周期の半分の待ちが加わる。
- **feed と global を分ける理由:** 1本の要求で両方を待つと、global の更新で要求が戻る。その要求が往復している間に来た書き込みは、要求が戻るまで待たされる。global を別スレッドの要求で受け取るので、feed の要求はほぼ常に書き込みリージョンで待機している。

### パーティションが保存する記録

アイテムとは別の名前空間（`kotoy-replication-v1` column family の先頭バイト `0x02`）に保存する。[DocumentPartition](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt)

| 記録 | 書き込みリージョン | 他リージョン |
| --- | --- | --- |
| `lsn` | 最後に採番した LSN | 最後に適用した LSN |
| `global` | ack の最小値。他リージョンがなければ `lsn` | feed で受け取った値（自分の `lsn` 以下） |
| `mode` | `writer` | `replica` |
| `feed/<LSN>` | `{"ts", "writes"}`。キーごとの最終値。`null` は削除 | 取り込んだ同じ内容 |
| `ack/<region>` | そのリージョンが確定を報告した最大 LSN | なし |

`mode` は最初の書き込みか取り込みで決まり、変わらない。取り込み側は `doc_write` を `not_write_region` で拒否し、書き込み側は `doc_replicate` を `not_replica` で拒否する。設定の誤りで2つのリージョンが同じグループに書き込むことを防ぐ。

## 整合性レベルごとの保証

| レベル | 書き込みの完了条件 | 読み取り | 保証が成り立つ理由 |
| --- | --- | --- | --- |
| Strong | 書き込みリージョンの global が自分の LSN 以上になる | 自リージョンでログ経由。返す版の LSN が自リージョンの global を超えていれば、書き込みリージョンの global が追いつくまで待つ | 下記 |
| Bounded | 書き込みリージョンで確定。遅れが上限に達していれば、書き込みリージョンが拒否する | 自リージョンでログ経由 | ack は実際の適用位置以下なので、書き込みリージョンが見積もる遅れは実際以上になる。見積もりで上限未満のときだけ受け付けるので、どのリージョンも遅れは K 版・T 秒以内に収まる |
| Session | 書き込みリージョンで確定 | session token の LSN に達した自リージョンのメンバー。2秒待って届かなければ書き込みリージョン | token は観測した最大 LSN。それ以上のメンバーだけが答えるので、自分の書き込みが読め、読み取りが巻き戻らない |
| Consistent Prefix | 書き込みリージョンで確定 | 自リージョンの決まったメンバー | 各メンバーは LSN 順に適用するので、見えるのは常に書き込み順の接頭辞。同じメンバーなので巻き戻らない |
| Eventual | 書き込みリージョンで確定 | 自リージョンのランダムなメンバー | 接頭辞であることは同じ。メンバーが変わると巻き戻り得る |

### Strong が線形化可能である理由

1つのパーティション内で考える。

- **書き込み:** 完了を返すのは global ≥ L になった後。このとき全リージョンが L を適用済みなので、それ以降に始まるどのリージョンのログ経由の読み取りも、L 以降の状態を返す。
- **読み取り:** 自リージョンで状態（LSN = L）を読んだ後、global ≥ L を確認してから返す。確認なしに返すと、次の順序で線形化に違反する。
    1. tokyo が LSN 42 を確定する（virginia は未着）。
    2. tokyo のクライアントが Strong で LSN 42 の値を読む。
    3. その後、virginia のクライアントが Strong で読むと、LSN 41 の値が返る。
- **待ち方:** 最新の global は書き込みリージョンにあるので、ゲートウェイは書き込みリージョンに `doc_status(min_global=L)` を送り、そこで待たせる。global が L に達すると、片道の遅延で完了が分かる。
- **時間切れ:** `strongTimeoutMs`（既定10秒）までに global が届かなければエラーを返す。このとき書き込み自体は書き込みリージョンで確定している可能性がある。結果が不明な書き込みは、同じ `request_id` で再送すれば最初の結果を受け取れる。

### Bounded staleness の判定を状態機械で行う理由

拒否するかどうかは、`doc_write` を適用するときに状態機械が決める。

```text
slowest = min(ack/<region>)              # command.regions（他リージョン）について
versions = lsn - slowest
millis   = command.ts - feed/<slowest+1>.ts
versions >= K または millis >= T なら throttled
```

- **決定的な判断:** 判定に使う値（ack、feed の ts、命令に含まれる時刻と他リージョンの一覧）はすべてログの中にある。そのため、どのメンバーで適用しても同じ判断になる。
- **受付記録を残さない:** `throttled` の結果は受付記録に残さない。同じ `request_id` の再送は、そのときの ack で判定し直す。ゲートウェイは `throttleTimeoutMs` まで20ms 間隔で再送する。
- **往復は1回:** ゲートウェイは他リージョンに問い合わせない。書き込みリージョンへの1往復で、書き込みと判定が済む。

## 障害時の振る舞い

| 障害 | 振る舞い |
| --- | --- |
| 書き込みリージョンのリーダー停止 | 同じリージョンの残り2メンバーで再選挙する。LSN・feed・ack はログにあるので失われない |
| 他リージョンのリーダー停止 | 新しいリーダーのレプリケーターが、自グループの `lsn` の続きから取り込む |
| 他リージョン全体の停止 | Strong の書き込みは時間切れになる。Bounded は K 回の書き込みの後に `throttled` になる。Session・Prefix・Eventual の書き込みは続けられる |
| 書き込みリージョン全体の停止 | そこを書き込みリージョンとするパーティションには書き込めない。他のパーティションへの書き込みは続く（Strong・Bounded を除く）。他リージョンは取り込み済みの状態を読める。フェイルオーバーは未実装 |
| 応答の喪失 | 同じ `request_id` で再送すれば、最初の結果が返る |

## 適用範囲と検証

書き込みリージョンはパーティションごとに固定で、フェイルオーバーと、1つのパーティションへの複数リージョンからの書き込みは未実装である。物理パーティション数は作成時に固定する。プロセスは1台のホストのループバックで動かし、リージョン間の遅延は呼び出しの前後に待ちを入れて再現する。通信の遮断（ネットワーク分断）は再現できない。今後の予定は[ロードマップ](../roadmap.md#次にやること)にある。

- 採番、条件付き書き込み、取り込みの欠番・重複、役割の固定、ack と global の計算、single region の global、Bounded の拒否と再判定、待機する問い合わせの起床条件を、1つの RocksDB で検証する。[単体テスト](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt)
- 2リージョン・2パーティションの6プロセスで、条件付き書き込みとバッチ、session token の引き継ぎ、Strong の書き込み直後に他リージョンで古い値を読まないこと、他リージョン停止中の Bounded の拒否と復帰、取り込み側リーダーの停止を検証する。single region の3プロセスでは、Strong の書き込みと、メンバーを強制終了した後の再送を検証する。[Python 統合テスト](../../python/test_client.py)
- 障害を注入しながら操作の履歴を記録し、各レベルの約束を検査する。[Jepsen 風の検証](../guides/jepsen.md) · [検査器のテスト](../../python/test_jepsen.py)

### 障害を注入した検査の結果

2026-12-08、3リージョン（RTT は tokyo–osaka 10ms、tokyo–virginia 80ms、osaka–virginia 90ms）、リージョンごとに1クライアント、`--seed 7`。mixed の障害は、virginia n1 の強制終了 → virginia n1 の一時停止 → osaka 全体の停止 → tokyo n2 の強制終了 → tokyo n1 の一時停止の順で、それぞれ3秒続けた。

| レベル | 時間 | 障害 | ok / fail / info | 必須の検査 | 必須でない検査で見つかった違反 |
| --- | ---: | --- | --- | --- | --- |
| eventual | 15秒 | なし | 774 / 0 / 0 | 合格 | linearizable 326、session 326、monotonic 32 |
| strong | 30秒 | mixed | 327 / 4 / 0 | 合格 | なし |
| session | 30秒 | mixed | 1358 / 0 / 1 | 合格 | linearizable 90 |
| bounded（K=5） | 30秒 | mixed | 530 / 8 / 2 | 合格 | linearizable 106、session 82 |

- **Strong:** osaka の停止は3秒で、全リージョンの ack を待つ上限（5秒）より短い。書き込みは osaka の復帰を待って完了し、`info` は0件だった。`fail` の4件は、停止中の osaka での読み取りである。リージョンごとに2クライアントにした30秒の実行（582件）でも違反はなかった。
- **Session:** 他のクライアントが書いた値を古く読むことはある（linearizable 違反）。自分が書いた値・読んだ値より古い状態は返していない。`info` の1件は、tokyo n2 を強制終了した直後に n2 へ送った書き込みである。
- **Bounded:** 遅れは K 以内に収まった。`fail` の8件のうち6件は osaka の停止中の `throttled`、2件は読み取りの失敗である。`info` の2件は tokyo n2 の強制終了直後の書き込み。書き込みリージョン以外では、自分の書き込みが届く前に読むことがある（session 違反）。この実装の Bounded は、他リージョンでの read-your-writes を約束しない。
- **Eventual の履歴を強いレベルで検査すると:** Strong・Bounded・Session の検査では不合格になり、Prefix・Eventual では合格する。検査器が弱いレベルの振る舞いを見分けられることを示す。

| Eventual の履歴を検査したレベル | 合否 | 必須の検査で見つかった違反 |
| --- | --- | --- |
| strong | 不合格 | linearizable 326、session 326、monotonic 32 |
| bounded | 不合格 | bounded 258、monotonic 32 |
| session | 不合格 | session 326、monotonic 32 |
| prefix | 合格 | - |
| eventual | 合格 | - |

Eventual でも `prefix` の違反は0件だった。この実装ではどのメンバーも LSN 順に適用するので、Eventual でも書き込み順の途中までの状態しか返さない。Cosmos DB の Eventual は、書き込み順と異なる順序で値が見えることがある。
