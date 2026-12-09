# 実験で確かめる

設計ページに書いた振る舞いを、手元で起こして確かめる8つの実験です。どの実験も、一時ディレクトリーにアカウントを起動し、終わると止めて消します。リージョン間の遅延は擬似 RTT で加えます。

## 準備

リポジトリーのルートでビルドしてから、スクリプトを実行します。

```sh
./gradlew :server:installDist
PYTHONPATH=python python3 examples/labs/01_quorum.py
```

| 実験 | スクリプト | 構成 | 時間 | 関係する問 |
| --- | --- | --- | --- | --- |
| 1 | [01_quorum.py](../../examples/labs/01_quorum.py) | single region（3メンバー） | 約50秒 | [問 2-1](README.md#2-リージョンの中の複製) |
| 2 | [02_replication_and_session.py](../../examples/labs/02_replication_and_session.py) | tokyo・osaka、RTT 100 ms | 約9秒 | [問 4-1](README.md#4-リージョンの間の複製と整合性) |
| 3 | [03_write_latency_by_level.py](../../examples/labs/03_write_latency_by_level.py) | tokyo・osaka、RTT 100 ms を2回 | 約20秒 | [問 4-2](README.md#4-リージョンの間の複製と整合性) |
| 4 | [04_bounded_staleness.py](../../examples/labs/04_bounded_staleness.py) | tokyo・osaka、Bounded staleness | 約12秒 | [問 4-3](README.md#4-リージョンの間の複製と整合性) |
| 5 | [05_retry_and_conditions.py](../../examples/labs/05_retry_and_conditions.py) | standalone | 約6秒 | [問 2-2・2-3](README.md#2-リージョンの中の複製) |
| 6 | [06_planned_failover.py](../../examples/labs/06_planned_failover.py) | tokyo・osaka、RTT 100 ms | 約11秒 | [問 5-1](README.md#5-障害とフェイルオーバー) |
| 7 | [07_partition_and_auto_failover.py](../../examples/labs/07_partition_and_auto_failover.py) | tokyo・osaka、自動フェイルオーバー | 約20秒 | [問 5-2](README.md#5-障害とフェイルオーバー) |
| 8 | [08_index_and_scanned.py](../../examples/labs/08_index_and_scanned.py) | standalone、物理パーティション4つ | 約6秒 | [問 3-1](README.md#3-データの分け方とクエリ) |

出力の例は、1台の Mac で、ほかに重い処理がないときに実行したものです。時間や件数は回ごとに変わります。変わる範囲は各実験の「回ごとに変わる値」に書いています。ビルドなどの重い処理と同時に動かすと、この範囲を大きく外れます。特に Strong は、1件の書き込みで Raft の確定を3回待つので、影響が大きく出ます。

各実験は、出力の例を開く前に、「予想」の問いに自分の答えを出してから動かします。予想と違った点が、読み直すところです。

実験の中の `stop_node` はメンバーを SIGKILL で止めます（クラッシュと同じ）。`pause_node` は SIGSTOP で凍らせます（長い GC の停止と同じで、接続は保ったまま何も答えない）。

実験 1・7 は、Raft のロールとドライバーの再試行の理由をコンソールの HTTP API（`/api/status`・`/api/execute`）から読み、実験 8 はクエリが読んだ件数を `/api/execute` から読みます。Python のクライアントは、これらを返さないためです。

## 実験 1: 過半数で確定する

**目的:** 3台のグループが、1台を失っても書き込みを続け、2台を失うと止まることを確かめます。失敗が返った書き込みが、後で確定していることがある点も見ます。

**予想:** [3] で2台目を止めた後の書き込み o3 は失敗を返します。止めた1台を戻したとき、o3 はあるでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/01_quorum.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] wrote o1 (_lsn=1); Raft roles: {1: 'follower', 2: 'follower', 3: 'leader'} -> leader is local/3
    [2] stopped the leader local/3: write o2 still succeeded in 0.46 s (_lsn=2)
        Raft roles now: {1: 'follower', 2: 'leader', 3: '?'} (2 of 3 members are a majority)
    [3] stopped local/1 too: only 1 of 3 members runs ({'local/1': 'stopped', 'local/2': 'running', 'local/3': 'stopped'})
        write o3 failed after 30.6 s: Failed RaftClientRequest:client-3F28E87E5BA3->n3@group-0D23144D67CC
        a session read of o1 still answers from the surviving member in 0.01 s: step=1
    [4] started local/1 again: o3 before any resend: present (_lsn=3), the 'failed' write committed
        resent o3 with the same request_id: ok in 0.01 s (_lsn=3)
        next write o4 got _lsn=4; Raft roles: {1: 'follower', 2: 'leader', 3: '?'}
        items in c1: ['o1', 'o2', 'o3', 'o4']
    ```

**何が起きたか**

- **[2] リーダーを止める:** 残りの2台が新しいリーダーを選び、o2 を確定しました。2台は3台の過半数です。ドライバーは新しいリーダーに送り直すので、アプリにはエラーが返りません。かかった時間（0.46 秒）の大半は、選挙を待つ時間です。
- **[3] 2台目を止める:** 残った1台は過半数にならないので、o3 を確定できません。ドライバーは最大 30 秒送り直してから `KotoyError` を返しました。メッセージの `Failed RaftClientRequest:…->n3@group-…` は Ratis のもので、最後に送った宛先（ここでは n3。回によって変わる）を示すだけです。届いたかどうか分からない失敗の典型で、[結果が分からないとき](../guides/python.md#結果が分からないとき)の扱いになります。一方、Session の読み取りは、自リージョンのメンバー1台にログを通さずに聞くので、残った1台が答えました。
- **[4] 1台を戻す:** 失敗が返ったはずの o3 が確定していました。o3 は local/2 のログに入っていて、local/1 が戻って過半数がそろった時点で確定しました。同じ `request_id` で送り直すと、二重には書かず、確定した結果（`_lsn=3`）を返します。

**回ごとに変わる値:** 最初のリーダーの番号、[2] の時間（0.46〜0.78 秒）、[3] の時間（30.0〜30.6 秒）。

**関連する設計:** [Raft と冗長性](../architecture/raft.md) · [応答喪失後の再送](../architecture/raft.md#応答喪失後の再送) · [合意と過半数（Raft）](background.md#合意と過半数raft)

**考えてみる**

**問 L1-1.** 5台のグループなら、何台まで止めても書き込めますか。

??? note "答え"
    2台です。5台の過半数は3台なので、3台が動いていれば確定できます。台数を増やすと止まってよい台数が増えますが、1件の確定に必要な応答の数も増えます。

**問 L1-2.** [4] で o3 が確定しないこともあります。どんな場合ですか。

??? note "答え"
    o3 を持つ local/2 が止まり、o3 を持たない local/1 と local/3 が動いている場合です。2台は過半数なので、o3 を持たないまま新しいリーダーを選んで先へ進み、local/2 が戻ると、そのログの o3 は新しいリーダーのログで上書きされます。どちらになるかはアプリには分からないので、失敗は「結果が分からない」として扱い、同じ `request_id` で送り直します。

## 実験 2: 複製の遅れとセッション

**目的:** 書き込みリージョン以外のリージョンが遅れて書き込みを受け取ることと、セッショントークンがその遅れを隠す範囲を確かめます。

**予想:** [2] で、tokyo が書いた直後に osaka が Eventual で読むと、10回のうち何回古い値が見えるでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/02_replication_and_session.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] account up: p0 write region tokyo, consistency session, tokyo/osaka RTT 100 ms
    [2] 10 times: tokyo writes o1, osaka reads it at once with eventual -> 9 stale reads
    [3] tokyo committed LSN 11; client.status() right after, lsn per region: {'tokyo': 11, 'osaka': 7}
        0.5 s later: {'tokyo': 11, 'osaka': 11} (each value is what one member of that region has applied)
    [4] tokyo wrote o2 (_lsn=12); session tokens: tokyo {'0': {'epoch': 0, 'lsn': 12}}, osaka {'0': {'epoch': 0, 'lsn': 7}}
        osaka session read with its own token at once: None (session = your own writes only)
    [5] copied the token to osaka; its session read waited 0.10 s and saw o2 (_lsn=12)
    ```

**何が起きたか**

- **[2] 古い読み取り:** tokyo の書き込みは tokyo の中で確定した時点で返ります。osaka が受け取るのは、その後に feed で届いたときです。片道だけで 50 ms かかるので、直後に読むとほぼ毎回古い値です。
- **[3] 遅れは数百ミリ秒で解ける:** osaka の LSN は 0.5 秒後に tokyo に追いつきました。
- **[4] トークンは自分のセッションの分だけ:** osaka のクライアントのトークンは、osaka 自身が読んだ位置（LSN 7）です。tokyo の書き込みを待つ理由がないので、まだ届いていない o2 は見えません。
- **[5] トークンを渡す:** tokyo のトークンを受け取ると、osaka のドライバーは、osaka のメンバーが LSN 12 まで取り込むのを待ってから読みます。待ったのは 0.10 秒でした。

**回ごとに変わる値:** [3] の osaka の LSN（6〜8）、osaka のトークンの LSN（2〜7）、[5] の待ち時間（0.05〜0.10 秒）。

`client.status()` が返すのは、各リージョンの1メンバーが適用した位置です。そのメンバーがフォロワーなら、リーダーより遅れた値になることがあります。

**関連する設計:** [1件の書き込みが全リージョンに届くまで](../architecture/multi-region.md#1件の書き込みが全リージョンに届くまで) · [整合性レベルごとの保証](../architecture/multi-region.md#整合性レベルごとの保証) · [Session の読み取り](code-tour.md#session-の読み取り)

**考えてみる**

**問 L2-1.** [2] を Eventual ではなく Consistent prefix で読んでも、古い値は見えますか。

??? note "答え"
    見えます。Consistent prefix が約束するのは、書き込みの順序を飛ばさずに見せることで、遅れの大きさは制限しません。

**問 L2-2.** osaka のクライアントが一度 o2 を読んだ後、osaka の別のメンバーに読み取りが向くと、o2 が消えて見えることはありますか。

??? note "答え"
    ありません。ドライバーは、読み取りの結果の位置（epoch と LSN）もトークンに加えます。次の Session の読み取りは、その位置まで取り込んだメンバーからしか答えを受け取りません。

## 実験 3: 整合性レベルと書き込みの遅延

**目的:** Strong の書き込みが、他のリージョンの適用を待つ分だけ遅くなることを確かめます。

**予想:** RTT 100 ms のとき、Strong の書き込みは Session より何 ms ほど遅くなるでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/03_write_latency_by_level.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] session: 20 upserts from tokyo, median   25.9 ms (min 14.1, max 77.2); osaka has the last one at once: False
    [2] strong : 20 upserts from tokyo, median  173.9 ms (min 163.1, max 243.7); osaka has the last one at once: True
    [3] strong costs 148 ms more per write: osaka must fetch, commit and acknowledge it, at least one 100 ms round trip
    ```

**何が起きたか**

- **Session:** tokyo の Raft グループで確定した時点で返ります。返った直後の osaka には、まだ届いていません。
- **Strong:** osaka が取り込んで確定し、ack を返して、global LSN が書き込みの LSN に届くまで待ちます。osaka は取り込みの要求を tokyo で先に待たせているので、往復1回（取り込みの片道と ack の片道）と、Raft の確定3回（tokyo での書き込み、osaka での取り込み、tokyo での ack）がかかります。差の 148 ms は、往復の 100 ms と、確定2回分です。返った直後の osaka には、もう届いています。

**回ごとに変わる値:** Session の中央値（19〜26 ms）、Strong の中央値（166〜175 ms）、差（142〜154 ms）。

**関連する設計:** [Strong の書き込みが待つもの](code-tour.md#strong-の書き込みが待つもの) · [複数リージョンの測定結果](../performance/multi-region.md)

**考えてみる**

**問 L3-1.** RTT を 100 ms から 300 ms にすると、2つの中央値はどう変わりますか。

??? note "答え"
    Session はほとんど変わりません。tokyo の中で確定すれば返るからです。Strong は約 200 ms 増えます。osaka との往復1回を待つからです。

**問 L3-2.** osaka（RTT 100 ms）に加えて virginia（RTT 150 ms）を足すと、Strong の書き込みは何で決まりますか。

??? note "答え"
    最も遠い virginia との往復です。global LSN は全リージョンの ack の最小値なので、最後に ack を返すリージョンを待ちます。[複数リージョンの測定結果](../performance/multi-region.md)は、この3リージョンの構成で測っています。

## 実験 4: Bounded staleness の上限

**目的:** Bounded staleness が、他のリージョンの遅れを K 版以内に保つために、書き込みを拒否することを確かめます。

**予想:** K = 5 で osaka を止めると、tokyo の書き込みは何件成功するでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/04_bounded_staleness.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] bounded staleness K=5 versions, T=60 s; (osaka acked, tokyo lsn) = (1, 1)
    [2] stopped every osaka member: {'osaka/1': 'stopped', 'osaka/2': 'stopped', 'osaka/3': 'stopped'}
        write o1: ok (_lsn=2)
        write o2: ok (_lsn=3)
        write o3: ok (_lsn=4)
        write o4: ok (_lsn=5)
        write o5: ok (_lsn=6)
    [3] write o6: rejected with 'throttled' after 2.0 s of retries; 5 writes succeeded while osaka was away
        (osaka acked, tokyo lsn) = (1, 6): osaka already trails by K versions
    [4] started osaka again: write o6 ok in 0.02 s (_lsn=7); then (osaka acked, tokyo lsn) = (7, 7)
    ```

**何が起きたか**

```mermaid
flowchart LR
    l1["LSN 1<br/>osaka の ack"] --> l2["2"] --> l3["3"] --> l4["4"] --> l5["5"] --> l6["6"] -. "7 は拒否" .-> l7["7"]
```

- **[2] 5件まで成功する:** osaka が最後に ack した LSN は 1 です。tokyo は LSN 6 まで書けます。
- **[3] 6件目を拒否する:** osaka が取り込んでいない版は、LSN 2〜6 の5つ（= K）です。LSN 7 を書くと6つになり、上限 K = 5 を超えます。tokyo の書き込みリージョンは `throttled` を返します。ドライバーは `throttle_timeout_ms`（この実験では2秒）の間送り直し、それでも通らなければアプリに返します。
- **[4] 戻ると書ける:** osaka が戻って ack を返すと、遅れが K 未満になり、同じ書き込みが通ります。

この実験の数値は、回によって変わりません（[4] の時間だけ 0.02〜0.03 秒）。

**関連する設計:** [整合性レベルごとの保証](../architecture/multi-region.md#整合性レベルごとの保証) · [整合性モデル](background.md#整合性モデル)

**考えてみる**

**問 L4-1.** この実験で、T = 60 秒の上限は効きましたか。T で拒否させるには、どう変えますか。

??? note "答え"
    効いていません。osaka を止めていたのは数秒で、先に K に達しました。T は、他のリージョンがまだ取り込んでいない最も古い書き込みからの経過時間です。K を大きくして（例えば 1,000）、osaka を止めたまま60秒以上書き続けると、T で拒否されます。

**問 L4-2.** Session のアカウントで同じことをすると、どうなりますか。代わりに何を失いますか。

??? note "答え"
    tokyo は書き続けられます。代わりに、osaka が戻るまで osaka の読み取りは古いままで、遅れに上限がありません。Bounded staleness は、遅れの上限を守るために書き込みの可用性をあきらめ、Session は可用性を保つために遅れの上限をあきらめています。

## 実験 5: 再送と条件付き書き込み

**目的:** 同じ `request_id` の再送が一度だけ書くこと、`if_match` が割り込んだ更新を見つけること、バッチが全部か何もないかで書くことを確かめます。

**予想:** 同じ `request_id` で2回 upsert すると、パーティションの LSN はいくつ進むでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/05_retry_and_conditions.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] upsert o1 twice with request_id 4024e4a9...: _lsn 1 then 1; partition LSN is 1 (one write, not two)
        the same body without request_id (a new id each time) writes again: _lsn 2
    [2] replace o1 with if_match=2 after another writer moved it to _lsn 3: rejected with 'precondition_failed'
        re-read and retried with if_match=3: ok, total=25 (_lsn 4)
    [3] batch (create o2, upsert o3, replace missing): rejected with 'not_found', per operation ['ok', 'ok', 'not_found']
        items in c1 afterwards: ['o1']; partition LSN 4 -> 4 (nothing written)
        without the bad operation: committed as one write, _lsn 5 for ['o2', 'o3']
    ```

**何が起きたか**

- **[1] 再送:** 2回目は受付記録から初回の結果を返し、LSN を進めません。`request_id` を渡さないと、呼び出しのたびに新しい ID になるので、同じ内容でも2回書きます。
- **[2] 割り込みの検出:** 読んだ時点の `_lsn`（2）を `if_match` に渡しました。間に別の更新が入って `_lsn` が 3 になっていたので、拒否されました。読み直して `if_match=3` で送ると成功します。
- **[3] バッチ:** 3つ目の操作が `not_found` なので、1つ目と2つ目も書かず、LSN も進みません。`results` で、どの操作が失敗したかが分かります。

**回ごとに変わる値:** `request_id` だけです。

**関連する設計:** [トランザクションの分離と確定](../architecture/transactions.md) · [1件の upsert](code-tour.md#1件の-upsert) · [冪等な再送](background.md#冪等な再送) · [楽観的並行性制御](background.md#楽観的並行性制御)

**考えてみる**

**問 L5-1.** アプリが、応答を受け取れなかった `create_item` を `request_id` を渡さずに呼び直しました。1回目が確定していた場合、何が返りますか。

??? note "答え"
    `conflict` です。2回目は新しい `request_id` なので、受付記録で初回の結果を返せず、新しい書き込みとして判定されます。アイテムはもうあるので、作成は失敗します。同じ `request_id` を渡していれば、初回の結果（成功）が返ります。

**問 L5-2.** [3] で、失敗したバッチが LSN を使わないのはなぜですか。

??? note "答え"
    すべての操作の条件を判定してから書くかどうかを決め、書くときにだけ LSN を1つ進めるからです。成功した書き込みだけが LSN を使うので、LSN に欠番ができず、他のリージョンは LSN が1つずつ進むことで取りこぼしを見つけられます。

## 実験 6: 計画フェイルオーバー

**目的:** 書き込みが続く中でパーティションの書き込みリージョンを移しても、確定した書き込みを1件も失わないことを確かめます。

**予想:** 書き込みリージョンを移している間に tokyo のクライアントが書いた書き込みは、失敗するでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/06_planned_failover.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] p0 write region tokyo, epoch 0; tokyo client wrote 10 items, median 19 ms
    [2] account.failover(0, 'osaka') returned {'partition': 0, 'from': 'tokyo', 'to': 'osaka', 'epoch': 1, 'start': 47, 'startedAt': 1796796817957, 'force': False, 'reason': 'manual', 'undone': {'tokyo': 0}, 'pending': False}
        meanwhile the tokyo client wrote 42 items: 0 failed, slowest 593 ms (fenced, then re-routed by the driver)
    [3] p0 write region osaka, epoch 1
    [4] osaka holds 52 items; of the 52 the tokyo client had acknowledged, missing: none
    [5] tokyo client writes now go to osaka: median 128 ms (was 19 ms); osaka client: 23 ms
        modes: tokyo=replica, osaka=writer; lsn right after the burst: tokyo=63, osaka=72 (tokyo now replays osaka's feed)
    ```

**何が起きたか**

- **[2] 止めて、追いつかせて、移す:** コントロールプレーンは tokyo の書き込みを止め（`fenced`）、osaka が tokyo の LSN（47）まで取り込むのを待ってから、osaka で epoch 1 を始めました。osaka は tokyo が確定した書き込みをすべて持っているので、取り消しは0件（`undone: {'tokyo': 0}`）です。
- **書き込み中のクライアント:** 止められている間の書き込みは `fenced` で拒否されますが、ドライバーが構成を読み直して osaka に送り直すので、アプリには失敗が返りませんでした。最も遅い1件（593 ms）が、その待ちです。
- **[4] 欠けていない:** tokyo のクライアントが成功を受け取った52件は、すべて osaka にあります。
- **[5] 移した後の遅さ:** 書き込みは osaka の Raft グループで確定するので、tokyo のクライアントの書き込みは osaka との往復（100 ms）の分だけ遅くなります。tokyo は複製先になり、osaka の feed を取り込みます。

**回ごとに変わる値:** フェイルオーバー中の書き込みの件数（27〜42）、最も遅い1件（351〜593 ms）、`start`（32〜47）、書き込みの中央値（tokyo は移す前 19〜22 ms、移した後 124〜128 ms、osaka は 19〜26 ms）。

**関連する設計:** [フェイルオーバー](../architecture/multi-region.md#フェイルオーバー) · [書き込みリージョンを移す](../guides/operations.md#書き込みリージョンを移す) · [フェンシング](background.md#フェンシング)

**考えてみる**

**問 L6-1.** 止められる直前に tokyo で確定した書き込みの成功が、ネットワークの都合でクライアントに届かなかったとします。ドライバーが同じ `request_id` で osaka に送り直すと、二重に書かれますか。

??? note "答え"
    書かれません。osaka は tokyo の feed を取り込むときに、受付記録も作ります。osaka は送り直しに、tokyo での初回の結果を返します。

**問 L6-2.** この実験では、tokyo のクライアントの書き込みが移した後に遅くなりました。tokyo の近くの利用者が多いパーティションなら、どうしますか。

??? note "答え"
    そのパーティションの書き込みリージョンを tokyo に戻します。書き込みリージョンはパーティションごとに選べるので、利用者の多いリージョンにパーティションごとに置けます（[構成](../architecture/multi-region.md#構成)）。

## 実験 7: 分断と自動フェイルオーバー

**目的:** 書き込みリージョンがネットワークから切り離されたときに、自動フェイルオーバーで書き込みが再開することと、Session では成功を返した書き込みを失い得ること、リースが2つの書き込みリージョンの重なりを防ぐことを確かめます。

**予想:** tokyo を切り離した後も、tokyo のクライアントには成功が返るでしょうか。返るなら、それらの書き込みは最後にどうなるでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/07_partition_and_auto_failover.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] p0 write region tokyo; auto failover after 2 s, so tokyo writes under a 1 s lease
    [2] isolated tokyo from osaka and the control plane after 49 acknowledged writes
    [3] failover event: reason=automatic, force=True; epoch 1 started in osaka at +3.65 s from LSN 49; write_region(0) = osaka
    [4] healed at +8.0 s; tokyo rejoined as a replica 0.95 s later and undid 28 writes
    [5] tokyo client: 49 acks before the cut (0 later lost); 28 acks after it, the last at +0.52 s (28 later lost)
        its next write t78 stalled until +8.08 s (after the heal), then landed in osaka; errors the client saw: none
        a traced tokyo write sent at +1.5 s shows why: the driver retried {'no_lease': 11, 'unreachable': 26}, then got 'ok' in epoch 1
    [6] lost_writes(0, 'tokyo') holds 28 writes. tokyo's last ack was at +0.52 s and osaka started epoch 1 at +3.65 s: thanks to the lease, never both at once
    [7] final read from osaka: 91 items; lost ones present: none
    ```

時刻は、tokyo を切り離した時点から数えています。

```mermaid
sequenceDiagram
    participant A as tokyo のクライアント
    participant T as tokyo
    participant C as コントロールプレーン
    participant O as osaka
    Note over T,O: +0 s 切り離し
    A->>T: 書き込み
    T-->>A: 成功（osaka には届かない）
    Note over T: +0.5 s リースが切れ、no_lease で拒否
    Note over C: tokyo のリーダーが見えない状態が2秒続く
    Note over C: リースが確実に切れるまで待つ
    C->>O: +3.65 s epoch 1 を LSN 49 から始める
    Note over T,O: +8 s 分断が直る
    C->>T: 複製先にする
    Note over T: LSN 50〜77 を取り消し、lost/ に記録
    A->>O: 止まっていた書き込みが osaka で確定
```

**何が起きたか**

- **切り離しの後の成功:** tokyo はリースが残っている間、書き込みを確定して成功を返しました（28件）。osaka には届いていません。
- **リースが切れる:** tokyo のリースは、最後に更新を求めた時刻から1秒で切れます。最後の成功は +0.52 秒で、それ以降、tokyo は `no_lease` で拒否しました。ドライバーは送り直し続けるので、アプリにはエラーが返らず、書き込みが止まって見えました。
- **[3] osaka で再開する:** コントロールプレーンは、tokyo にリーダーが見えない状態が2秒続いたのを見て、osaka に移すと決め、tokyo のリースが確実に切れるまで（リースの 1.1 倍と 200 ms）待ってから、osaka で epoch 1 を始めました。osaka は自分の LSN 49 から続けます。見えないと気づくのは1秒ごとの調整なので、2秒と1.3秒の和に0〜1秒が加わり、+3.65 秒になりました。tokyo のリーダーは切り離しの後も動いていて、書き込みも確定していました。自動フェイルオーバーの条件は、リーダーがいないことではなく、コントロールプレーンから見えないことです。
- **[4] 取り消す:** 分断が直ると、tokyo は複製先として戻り、LSN 50 以降の28件を取り消して `lost_writes` に記録しました。成功を返したのに取り消された書き込みで、これが Session での RPO です。
- **[6] 重ならない:** tokyo の最後の成功（+0.52 秒）は、osaka が書き込みを始めた時点（+3.65 秒）より前です。2つのリージョンが同時に成功を返した時間はありません。

**回ごとに変わる値:**

- osaka での epoch 1 の開始: +3.65〜3.98 秒。tokyo の最後の成功: +0.52〜0.88 秒。
- 取り消した件数: 28〜49件。切り離しの直前に成功し、osaka にまだ届いていなかった書き込みが1件取り消された回もあります。
- 分断が直ってから複製先になるまで: 0.21〜0.95 秒。

[分断とフェイルオーバーの検査結果](../architecture/multi-region.md#分断とフェイルオーバーの検査結果)の測定値と同じ範囲です。

**関連する設計:** [書き込みのリース](../architecture/multi-region.md#書き込みのリース) · [フェイルオーバーで失い得る書き込み（RPO）](../architecture/multi-region.md#フェイルオーバーで失い得る書き込みrpo) · [自動フェイルオーバーとリース](code-tour.md#自動フェイルオーバーとリース) · [リース](background.md#リース) · [RPO と RTO](background.md#rpo-と-rto)

**考えてみる**

**問 L7-1.** 同じ実験を Strong のアカウントで行うと、成功を返したのに取り消される書き込みは何件ですか。

??? note "答え"
    0件です。Strong の書き込みは osaka の ack を待ってから成功を返します。切り離しの後は ack が届かないので、tokyo の Raft グループで確定した書き込みにも成功は返らず、取り消されるのは成功を返していない書き込みだけです。代わりに、切り離しの後の書き込みは、Strong の待ちが時間切れで失敗するか、osaka で再開するまで待たされます。

**問 L7-2.** `auto_failover` を2秒から10秒にすると、取り消される件数と、書き込みが止まる時間はどう変わりますか。

??? note "答え"
    どちらも増えます。リースは `auto_failover` の半分（5秒）になるので、tokyo は切り離しの後も最大5秒、成功を返し続けます。その分が取り消されます。osaka で再開するのも、10秒の検出と、5秒のリースが切れるまでの待ちの後になります。短くすると両方減りますが、一時的な遅れでもリースの更新に失敗しやすくなります。

**問 L7-3.** リースがなかったら、[6] はどうなりますか。

??? note "答え"
    tokyo は分断が直るまで（+8 秒まで）成功を返し続けます。osaka は +3.65 秒から書き込みを始めるので、その間は2つのリージョンが同時に成功を返します。tokyo が成功を返した書き込みは、すべて取り消されます。

## 実験 8: インデックスと読む量

**目的:** セカンダリーインデックスとパーティションキーの等値条件が、クエリの読むアイテムの数をどれだけ減らすかを確かめます。

**予想:** インデックスのない `channel` の条件で数えるクエリは、1,000件のうち何件を読むでしょうか。

```sh
PYTHONPATH=python python3 examples/labs/08_index_and_scanned.py
```

??? example "出力の例（予想してから開く）"
    ```text
    [1] wrote 1000 orders for 20 customers in 20 batches; /status is indexed, /channel is not
    [2] indexed path: SELECT VALUE COUNT(1) FROM c WHERE c.status = 'open'
        rows=[250] partitionKey=None partitions asked=['0', '1', '2', '3'] scanned=250 {'0': 75, '1': 99, '2': 50, '3': 26} indexes={'/status'}
    [3] non-indexed path: SELECT VALUE COUNT(1) FROM c WHERE c.channel = 'web'
        rows=[250] partitionKey=None partitions asked=['0', '1', '2', '3'] scanned=1000 {'0': 300, '1': 400, '2': 200, '3': 100} indexes={None}
    [4] partition key: SELECT VALUE COUNT(1) FROM c WHERE c.customerId = 'c7'
        rows=[50] partitionKey=c7 partitions asked=['1'] scanned=50 {'1': 50} indexes={None}
    [5] partition key + index: SELECT VALUE COUNT(1) FROM c WHERE c.customerId = 'c7' AND c.status = 'open'
        rows=[12] partitionKey=c7 partitions asked=['1'] scanned=12 {'1': 12} indexes={'/status'}
    ```

`scanned` は、各物理パーティションが読んだアイテムの数です。`indexes` は、各パーティションが使ったインデックスのパス（使わなければ `None`）です。

**何が起きたか**

- **[2] と [3]:** `status` と `channel` は同じ分け方（4つの値に250件ずつ）ですが、インデックスのある `status` は250件、ない `channel` は1,000件を読みました。結果はどちらも250件です。パーティションキーの条件がないので、どちらも4つのパーティションすべてに問い合わせています。
- **[4]:** パーティションキーの等値条件があるので、ハッシュで決まる1つのパーティション（1）だけに問い合わせました。
- **[5]:** インデックスのキーは「コンテナー・パス・値・アイテムのキー」の順で、アイテムのキーは「コンテナー・パーティションキー・`id`」の順です。同じ値の中では、パーティションキーの順に並びます。`status` の値とパーティションキーの両方で範囲を絞れるので、条件に合う12件だけを読みました。

ハッシュでの配置は決まっているので、数値は回によって変わりません。

**関連する設計:** [クエリの実行](../architecture/query.md) · [セカンダリーインデックス](../architecture/query.md#セカンダリーインデックス) · [クエリ](code-tour.md#クエリ) · [ハッシュによる分割](background.md#ハッシュによる分割)

**考えてみる**

**問 L8-1.** `WHERE c.status IN ('open', 'paid')` では、`scanned` は合計何件になりますか。

??? note "答え"
    500件です。インデックスは IN の値ごとの範囲を読むので、`open` と `paid` の250件ずつを読みます。

**問 L8-2.** パーティションごとの `scanned` が均等でない（[3] では 300・400・200・100）のはなぜですか。

??? note "答え"
    物理パーティションは、パーティションキー（顧客）のハッシュで決まるからです。この実験の顧客は20人と少ないので、パーティションごとの顧客の数（6・8・4・2人）に偏りが出ます。顧客が多いほど、件数は均等に近づきます。
