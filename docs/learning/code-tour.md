# コードで追う

設計ページで読んだ仕組みを、ソースの関数の単位でたどります。各節は1つの要求の流れを追い、最後に、その流れが守っている性質と、一緒に読むとよいテストを挙げます。関数名で書いているので、エディターの検索で該当箇所を開けます。

## ソースの地図

Gradle のプロジェクトは `server`・`storage`・`sql` の3つで、Python のクライアントは `python/kotoydb` にあります。依存の向きは[設計の全体像](../architecture/overview.md#モジュールとパッケージ)にあります。

| 層 | ファイル | 役割 |
| --- | --- | --- |
| クライアント | [client.py](../../python/kotoydb/client.py) | `Client`・`Container`・`Batch`。ドライバーを子プロセスで起動し、JSON Lines でやり取りする |
| | [local.py](../../python/kotoydb/local.py) | `LocalAccount`。`kotoy start` でアカウントを1台のマシンに起動する |
| ドライバー | [Driver.kt](../../server/src/main/kotlin/kotoy/driver/Driver.kt) | パーティションの選択、整合性レベルごとの読み先、再試行、セッショントークン、クエリの分配とまとめ |
| メンバー | [Member.kt](../../server/src/main/kotlin/kotoy/partition/Member.kt) | 1つのパーティションの Raft サーバーを起動する |
| | [PartitionStateMachine.kt](../../server/src/main/kotlin/kotoy/partition/PartitionStateMachine.kt) | Ratis のステートマシン。ログの適用、ログに載る読み取り、ログを通さない読み取り、long poll、リースの印 |
| | [DocumentPartition.kt](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt) | 書き込みの判定と LSN、feed、ack と global、epoch と取り消し、feed の削除 |
| | [DocumentReads.kt](../../server/src/main/kotlin/kotoy/partition/DocumentReads.kt) | 1つの view からの読み取り。1件、論理パーティション、クエリの走査、インデックスの選択 |
| | [Command.kt](../../server/src/main/kotlin/kotoy/partition/Command.kt) | ログに載せる命令の型と、大きさの上限 |
| | [GroupClient.kt](../../server/src/main/kotlin/kotoy/partition/GroupClient.kt) | Ratis のクライアント。ログに載せる `submit` と、1メンバーから読む `readMember` |
| | [IndexKeys.kt](../../server/src/main/kotlin/kotoy/partition/IndexKeys.kt) | インデックスのキーの形式と範囲 |
| ノード | [Node.kt](../../server/src/main/kotlin/kotoy/node/Node.kt) | `kotoy node` の本体。`Replicator`（feed の取り込み、ack、global の取得、リースの更新） |
| コントロールプレーン | [ControlPlane.kt](../../server/src/main/kotlin/kotoy/launch/ControlPlane.kt) | フェイルオーバー、1秒ごとの調整、自動フェイルオーバー、リースの貸し出し、メンバーの変更 |
| | [ControlStore.kt](../../server/src/main/kotlin/kotoy/launch/ControlStore.kt) | コントロールプレーンの Raft グループ。構成の比較と書き換え、出来事、リースの判定 |
| 構成 | [Topology.kt](../../server/src/main/kotlin/kotoy/topology/Topology.kt) | 構成のモデル、`partitionOf`（ハッシュ）、リースの長さ |
| | [Faults.kt](../../server/src/main/kotlin/kotoy/topology/Faults.kt) | `KOTOY_FAULTS` による通信の遮断 |
| | [Wan.kt](../../server/src/main/kotlin/kotoy/topology/Wan.kt) | リージョン間の擬似 RTT（`--rtt`） |
| 起動と観察 | [Launcher.kt](../../server/src/main/kotlin/kotoy/launch/Launcher.kt) | `kotoy start` の本体。メンバーの起動、停止（SIGKILL）、一時停止（SIGSTOP）と再開（SIGCONT） |
| | [Console.kt](../../server/src/main/kotlin/kotoy/console/Console.kt) | Web コンソールと HTTP API（`/api/status`、`/api/execute` と trace など） |
| 保存 | [RocksReplica.kt](../../storage/src/main/kotlin/kotoy/storage/RocksReplica.kt) | RocksDB への同期 WriteBatch、受付記録、記録、インデックス、`View` |
| SQL | [Parser.kt](../../sql/src/main/kotlin/kotoy/sql/Parser.kt) · [Eval.kt](../../sql/src/main/kotlin/kotoy/sql/Eval.kt) · [Query.kt](../../sql/src/main/kotlin/kotoy/sql/Query.kt) · [Paging.kt](../../sql/src/main/kotlin/kotoy/sql/Paging.kt) | 構文解析、評価と組み込み関数、ルーティングとインデックスの範囲、ページングと継続トークン |

## 1件の upsert

`orders.upsert_item({...})` が、3台の過半数に複製され、RocksDB に保存されて、結果が戻るまでです。

```mermaid
sequenceDiagram
    participant P as Python Container
    participant D as Driver
    participant L as リーダーのメンバー
    participant F as フォロワー
    P->>D: JSON Lines（op: upsert, request_id）
    D->>D: パーティションを選び doc_write を作る
    D->>L: GroupClient.submit
    L->>L: startTransaction（命令の検査、リースの印）
    L->>F: ログを複製
    F-->>L: 保存した
    Note over L,F: 過半数が保存して確定
    L->>L: applyTransaction → DocumentPartition.write → RocksReplica.applyWrite
    F->>F: 同じ命令を適用
    L-->>D: lsn, epoch, ts
    D-->>P: items, session
```

1. **Python:** [client.py](../../python/kotoydb/client.py) の `Container.upsert_item` が `_write` を呼びます。`_write` は `request_id` を UUID で作ります。再試行しても、この1回の呼び出しの間は同じ ID です。`_Driver.call` が1行の JSON をドライバーの標準入力に書き、1行を読みます。`_checked` が、`status` が `ok` でなければ `WriteRejectedError` を送出します。再試行は Python ではなくドライバーが行います。
2. **パーティションの選択:** [Driver.kt](../../server/src/main/kotlin/kotoy/driver/Driver.kt) の `runDriver` が1行ずつ `execute` に渡します。`planned` がアイテムからパーティションキーを取り出し、`route` が `Topology.partitionOf` で物理パーティションを決めます。`SHA-256(コンテナー名 + "\0" + パーティションキー)` の先頭4バイトを整数とみなし、パーティション数を掛けて上位32ビットを取ります。
3. **命令の組み立てと再試行:** `write` が `doc_write` を組み立てます。中身は操作の一覧、`request_id`、ドライバーの時計で決めた `ts`、知っている epoch、書き込みリージョン以外のリージョンの一覧です。送れなかったときや、`not_write_region`・`fenced`・`no_lease` のときは、構成を読み直しながら最大30秒、`throttled` のときは `throttle_timeout_ms` の間、同じ `request_id` と操作で送り直します。送るたびに、epoch・`ts`・リージョンの一覧は入れ直します。
4. **リーダーが受け取る:** [GroupClient.kt](../../server/src/main/kotlin/kotoy/partition/GroupClient.kt) の `submit` が Ratis に送ります。リーダーの [PartitionStateMachine.kt](../../server/src/main/kotlin/kotoy/partition/PartitionStateMachine.kt) の `startTransaction` は、命令の大きさなどを検査します。リースを使うアカウントでリースが切れていれば、ログに入れる命令に `no_lease` の印を付けます。この後、Ratis がログを複製し、過半数が保存した時点で確定します。
5. **全メンバーが適用する:** 確定した項目を、各メンバーの `applyTransaction` が `DocumentPartition.write` に渡します。適用の後、`wake` で、この適用を待っていた long poll に答えます。
6. **書き込みの判定:** [DocumentPartition.kt](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt) の `write` は次の順に判定します。
    - **受付記録:** 同じ `request_id` の記録があれば、データを変えずに初回の結果を返します。
    - **拒否:** 書き込みリージョンでない、または epoch が違えば `not_write_region`、止めていれば `fenced`、リースの印があれば `no_lease`、遅れが上限に達していれば `throttled` を返します。拒否は受付記録に残さないので、再送はそのときの状態で判定し直されます。
    - **条件:** `plan` が操作ごとに、作成済みなら `conflict`、ないものの置き換え・削除なら `not_found`、`if_match` が `_lsn` と違えば `precondition_failed` を判定します。1つでも失敗すれば何も書かず、LSN も使いません。
    - **成功:** LSN を1つ進め、アイテムに `_lsn` と `_ts`（命令の `ts`）を付けます。インデックスの増減と、`feed/<LSN>`（新しい値と書く前の値）も用意します。
7. **保存:** [RocksReplica.kt](../../storage/src/main/kotlin/kotoy/storage/RocksReplica.kt) の `applyWrite` が、アイテム・記録・インデックス・受付記録・適用位置を1つの WriteBatch にまとめ、同期書き込みします。
8. **結果:** 結果の `lsn`・`epoch`・`ts` は `plan` が作り、Ratis がリーダーの結果をドライバーへ返します。ドライバーは Strong なら全リージョンを待ち（[Strong の書き込みが待つもの](#strong-の書き込みが待つもの)）、セッショントークンに `(epoch, LSN)` を加えます。返す `items` は、送ったアイテムに `_lsn` と `_ts` を付けたもので、メンバーから読み直してはいません。

**守っている性質**

- **適用は決定的:** 判定に使う値（`ts`、他のリージョンの一覧、リースの印）はすべて命令に入っているので、どのメンバーが適用しても同じ結果になります。
- **1回だけ適用:** 変更と適用位置が同じ同期バッチなので、クラッシュをはさんでも、各項目はちょうど1回適用されます。
- **欠番がない:** 成功した書き込みだけが LSN を使います。

**一緒に読むテスト:** [DocumentPartitionTest](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt) の `writesNumberSuccessfulBatchesAndCheckConditions` · [RocksReplicaTest](../../storage/src/test/kotlin/kotoy/storage/RocksReplicaTest.kt) の `lostResponseAcrossRestartReturnsFirstResultAndPreservesNewerData`、`abruptExitOnEitherSideOfApplyRecoversDataAndPositionTogether` · [test_client.py](../../python/test_client.py) の `test_1_conditions_batches_and_retries`

## Session の読み取り

書き込みリージョンでないリージョンで、Session の `read_item` を呼んだときです。

1. **トークンを付ける:** [Driver.kt](../../server/src/main/kotlin/kotoy/driver/Driver.kt) の `read` が、レベルがアカウント以下かを確かめ、`sessionRead` を呼びます。`sessionRead` は、そのパーティションのトークン `Seen(epoch, lsn)` を `min_epoch`・`min_lsn` として要求に付けます。
2. **自リージョンのメンバーに聞く:** 自リージョンのメンバーに順に、ログを通さない読み取り（`GroupClient.readMember`）で聞きます。最近失敗したメンバーは後回しにします。
3. **追いついているか:** メンバーでは、`PartitionStateMachine.queryStale` がロックの中で view を取り、ロックの外で [DocumentReads.kt](../../server/src/main/kotlin/kotoy/partition/DocumentReads.kt) の `read` を呼びます。view の `lsn` が `min_lsn` より小さいか、`epoch` が `min_epoch` より小さければ、`{"behind": lsn}` だけを返します。
4. **待つか、書き込みリージョンへ:** `behind` でない答えが返るまで、10 ms おきに最大2秒聞き直します。2秒たっても追いつかなければ、トークンを付けない要求を書き込みリージョンにログ経由で送ります。
5. **トークンを進める:** 読み取りの結果の `(epoch, LSN)` もトークンに加えます（`observe`）。読んだ位置より前に戻らないためです。

**守っている性質**

- **自分の書き込みが読める:** メンバーは LSN 順に適用するので、トークンの LSN 以上のメンバーは、セッションが見た書き込みをすべて持っています。
- **epoch も比べる:** 強制フェイルオーバーの後、古い epoch のままのメンバーは、取り消される書き込みを含む大きな LSN を持つことがあります。LSN だけで比べると、そのメンバーが答えてしまいます。

**一緒に読むテスト:** [test_client.py](../../python/test_client.py) の `test_2_session_token_carries_reads_across_regions` · [test_jepsen.py](../../python/test_jepsen.py) の `test_cutting_off_the_write_region_fails_over_and_session_keeps_its_promises`

## Strong の書き込みが待つもの

1. **確定の後に待つ:** [Driver.kt](../../server/src/main/kotlin/kotoy/driver/Driver.kt) の `write` は、確定した後に `awaitGlobal` を呼びます。他のリージョンがなければ、確定した時点で global も同じ LSN なので待ちません。
2. **global を問い合わせる:** `pollGlobal` は、書き込みリージョンのメンバーに `doc_status` を `min_global` と `wait_ms` 付きで送ります。メンバーは global が届くまで最大1秒、答えを保留します（`PartitionStateMachine.staleQuery` が待ち手を登録し、適用のたびに `wake` が答えます）。
3. **epoch を確かめる:** 答えの epoch が書き込んだ epoch と同じなら、global が書き込みの LSN に届いた時点で返ります。次の epoch で、その LSN が新しい epoch の開始位置以下なら、書き込みは新しい履歴に入っているので同じく数えます。それ以外で epoch が進んでいれば、書き込みはフェイルオーバーで切り捨てられたので失敗にします。
4. **global の計算:** 書き込みリージョンの [DocumentPartition.kt](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt) の `ack` が、各リージョンの ack の最小値を global にします。global は下がりません。

**守っている性質:** Strong の書き込みは、すべてのリージョンがその LSN を適用してから完了します。ack は各リージョンが実際に確定した LSN 以下なので、global は実際の値を超えません。

**一緒に読むテスト:** [DocumentPartitionTest](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt) の `globalIsTheLowestAcknowledgement`、`parkedReadsWakeOnlyOnNews` · [test_client.py](../../python/test_client.py) の `test_4_strong_writes_wait_for_every_region`

## リージョン間の取り込み

書き込みリージョン以外のリージョンが、feed を取り込んで ack を返すまでです。

```mermaid
sequenceDiagram
    participant R as osaka のリーダー（Replicator）
    participant O as osaka のグループ
    participant W as tokyo（書き込みリージョン）
    loop
        R->>W: doc_feed（after = 自分の lsn、最大1秒待つ）
        W-->>R: feed の続き（epoch 付き）
        R->>O: doc_replicate（自分のログで確定）
        O-->>R: 確定した lsn
        R->>W: doc_ack（確定した lsn）
        Note over W: ack の最小値で global を上げる
    end
```

1. **誰が取り込むか:** [Node.kt](../../server/src/main/kotlin/kotoy/node/Node.kt) の `runNode` は、パーティションごとに `Replicator` を起動します。`source` は、自分が自グループのリーダーで、自リージョンが書き込みリージョンでないときだけ、取り込み元を返します。リーダーが交代すると、新しいリーダーが自分の `lsn` の続きから取り込みます。
2. **feed を読む:** `step` が、書き込みリージョンのメンバーに `doc_feed`（`after` = 自分の LSN、最大64件、最大1秒待つ）を送ります。新しい書き込みがなければ、書き込みリージョンは答えを保留します。
3. **epoch を確かめる:** 返った feed の epoch が自分の epoch と違えば取り込みません。2つの履歴を混ぜないためです。
4. **自分のログで確定する:** feed の範囲を `doc_replicate` として自グループのログに載せます。`DocumentPartition.replicate` は、適用済みの LSN を読み飛ばし、欠番があればその手前までを適用して `gap` を返します。受付記録も作るので、フェイルオーバーの後に同じ `request_id` で再送されても、初回の結果を返せます。
5. **ack を返す:** `acknowledge` が、確定した LSN を `doc_ack` として書き込みリージョンのログに載せます。
6. **global を知る:** 別のスレッドの `learnGlobal` が、書き込みリージョンの global を long poll で読み、自グループに記録します。
7. **feed を消す:** `DocumentPartition.trim` が、global 以下で、最新から `feedRetention` 件より古いエントリーを消します。global より新しいエントリーは残るので、取り消しに使う書く前の値も残ります。

**一緒に読むテスト:** [DocumentPartitionTest](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt) の `regionsReplayTheFeedInOrderAndRejectGaps`、`theFeedKeepsOnlyWhatSomeRegionStillNeeds`、`boundedWritesWaitForTheSlowestRegion` · [test_client.py](../../python/test_client.py) の `test_9_replication_survives_a_remote_leader_failure`

## 自動フェイルオーバーとリース

書き込みリージョンの tokyo が切り離され、osaka へ自動フェイルオーバーし、tokyo が戻るまでです。

```mermaid
sequenceDiagram
    participant T as tokyo（書き込みリージョン）
    participant C as コントロールプレーン
    participant O as osaka
    T->>C: リースを更新（POST /api/lease）
    Note over T,C: ここで tokyo が切り離される
    Note over T: リースが切れると no_lease で拒否
    C->>C: tokyo にリーダーが見えない状態が afterMs 続いた
    C->>C: 最も進んだリージョン（osaka）を選び、決定を記録
    C->>C: リースの 1.1 倍 + 200 ms 待つ
    C->>O: doc_epoch（epoch + 1, writer）
    Note over O: 書き込みを受け付け始める
    Note over T,C: 分断が直る
    C->>T: doc_epoch（role replica, start, osaka の履歴）
    Note over T: osaka と食い違う LSN を取り消して lost/ に記録し、osaka を取り込む
```

1. **リースを借りる:** [Node.kt](../../server/src/main/kotlin/kotoy/node/Node.kt) の `renewLease` は、自分が書き込みリージョンのリーダーで、リースの残りが半分以下になったら、コントロールプレーンに `POST /api/lease` を送ります。リースの起点は、要求を送った時刻です。届いたリースは `PartitionStateMachine.extendLease` がメモリーに持ちます。
2. **リースを貸す:** [ControlStore.kt](../../server/src/main/kotlin/kotoy/launch/ControlStore.kt) の `lease` は、自分がリーダーで、構成がまだそのリージョンと epoch を書き込みリージョンとしていて、過半数のレプリカから 750 ms 以内に応答があったときだけ貸します。切り離されたコントロールプレーンのリーダーが、リースを貸し続けないためです。
3. **リースが切れる:** 切り離された tokyo のリーダーは、リースを更新できません。切れた後の書き込みには、`startTransaction` が `no_lease` の印を付け、全メンバーが拒否します。
4. **切り離しを見つける:** [ControlPlane.kt](../../server/src/main/kotlin/kotoy/launch/ControlPlane.kt) の `tick` が1秒ごとに全グループの状態を聞きます。`automaticFailover` は、書き込みリージョンにリーダーが見えない状態が `afterMs` 続くと、リーダーのいるリージョンのうち最も進んだものを選びます。比べるのは、最後に持つ書き込みの epoch、同じなら LSN です（Raft の投票と同じ比べ方）。
5. **決定を先に記録する:** `failover` は、移すという決定を `ControlStore.update` で構成に記録します。記録した時点から、tokyo はリースを借りられません。この後コントロールプレーンのリーダーが止まっても、次のリーダーが記録された決定を続けます。
6. **リースが切れるのを待つ:** `awaitLeases` が、リースの長さの 1.1 倍と 200 ms を待ちます。
7. **新しい epoch を始める:** osaka のグループに `doc_epoch` を送ります。[DocumentPartition.kt](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt) の `startEpoch` は、書き込みリージョンになる側では、いまの LSN を開始位置とし、ack を消して、epoch の記録を書きます。
8. **戻ったリージョンを複製先にする:** 分断が直ると、`tick` が tokyo のグループの古い epoch に気づき、`doc_epoch`（複製先。開始位置と osaka の epoch の履歴付き）を送ります。`startEpoch` は、自分の履歴（`history`）と osaka の履歴を比べ、両方が持つ最新の epoch の終わりまでを残します（`agreed`）。それより上の LSN を新しい順に、feed の書く前の値で戻し、受付記録を消して、`lost/<epoch>/<LSN>` に移します。epoch を飛ばしていなければ、取り消すのは開始位置より上です。開始位置まで届いていなかったリージョンは、自分の LSN を保ち、残りを新しい書き込みリージョンから取り込みます。

**守っている性質**

- **決定が先:** 構成の記録は、版と Raft の任期を比べて書き換えるので、2つのリーダーが別々の決定をしません。epoch は、確定した `doc_epoch` でだけ変わります。
- **重ならない:** 新しい epoch は、前の書き込みリージョンのリースがすべて切れてから始まります。時計の進み方の差が 10% 未満であることを前提にします。

**一緒に読むテスト:** [DocumentPartitionTest](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt) の `aFailoverUndoesWhatTheNewWriteRegionNeverReceived`、`aRegionBehindTheNewWriteRegionKeepsItsLsnAndPullsTheRestFromIt`、`aRegionThatMissedAnEpochUndoesWhatThatEpochReplaced`、`twoFailoversThatUndoTheSameLsnKeepBothUndoneWrites` · [ControlStoreTest](../../server/src/test/kotlin/kotoy/launch/ControlStoreTest.kt) の `aLeaderCutOffFromTheOthersStopsGrantingLeasesBeforeTheyCanElectAnother` · [test_operations.py](../../python/test_operations.py) の `test_automatic_failover_takes_over_and_undoes_what_tokyo_never_sent` · [test_partition.py](../../python/test_partition.py)

## クエリ

`query_items` が、パーティションに分かれた結果をまとめて返すまでです。

1. **Python:** [client.py](../../python/kotoydb/client.py) の `query_items` は `query_pages` を呼び、`continuation` が `None` になるまでページを読みます。
2. **解析とルーティング:** [Driver.kt](../../server/src/main/kotlin/kotoy/driver/Driver.kt) の `query` が、[Parser.kt](../../sql/src/main/kotlin/kotoy/sql/Parser.kt) の再帰下降の構文解析で SQL を木にします。[Query.kt](../../sql/src/main/kotlin/kotoy/sql/Query.kt) の `equality` が、WHERE の最上位の AND からパーティションキーの等値条件を探します。見つかれば1つのパーティション、なければ全パーティションに送ります。
3. **パーティションごとの要求:** `doc_read` に SQL、`scan_limit`（1,000）、続きの位置を入れ、要求ごとの整合性レベルで送ります。Strong・Bounded はログ経由、Session はトークン付き、という読み取りと同じ経路です。
4. **メンバーでの走査:** [DocumentReads.kt](../../server/src/main/kotlin/kotoy/partition/DocumentReads.kt) の `query` は、`bestIndex` で宣言済みのインデックスを選び（等値を範囲より優先）、インデックスかアイテムの範囲を走査します。読んだアイテムに WHERE をかけ、[Paging.kt](../../sql/src/main/kotlin/kotoy/sql/Paging.kt) の `PartitionScan` で、結果に要る分（上位の件数、途中までの集計など）だけを残します。1,000 件読んで残りがあれば、止まった位置を `next` で返します。
5. **ドライバーでまとめる:** `QueryPager` がクエリの形で処理を分けます。並べ替えのないクエリはパーティションを順に読み、ORDER BY は全パーティションの上位を合わせ、DISTINCT と集計は全部を読んでまとめます。次のページの位置は、クエリの指紋を含む継続トークン（`PageToken`）にします。

**守っている性質:** 評価は例外を投げません。型の合わない値が1件あるだけでクエリ全体を失敗させず、Cosmos DB と同じく `undefined` として扱うためです。インデックスの範囲には条件に合わないアイテムも入り得るので、WHERE は必ずかけ直します。

**一緒に読むテスト:** [QueryTest](../../sql/src/test/kotlin/kotoy/sql/QueryTest.kt) の `routingFindsAPartitionKeyEqualityInATopLevelAnd`、`partitionsSendOnlyWhatTheResultNeeds`、`largeResultsPageTheSameAsOneAnswer` · [DocumentPartitionTest](../../server/src/test/kotlin/kotoy/partition/DocumentPartitionTest.kt) の `indexesFindItemsWithoutScanningThePartition` · [test_client.py](../../python/test_client.py) の `test_6_queries_route_by_partition_key_or_fan_out`

## ログに載る読み取り

Strong と Bounded の読み取りは、書き込みと同じようにログに載ります。1件の読み取り（`read_item`）は適用の中で読み、範囲の読み取りとクエリは、長い走査が書き込みを止めないように適用の外で読みます。

1. **ログに載せる:** ドライバーは Strong・Bounded の読み取りを `submit` で送ります。パーティションのグループは Ratis の ReadIndex を使いません（`PartitionStateMachine.query` が拒否します）。
2. **適用では位置だけ進める:** [PartitionStateMachine.kt](../../server/src/main/kotlin/kotoy/partition/PartitionStateMachine.kt) の `applyTransaction` は、読み取りの項目では適用位置を1つ進めるだけです。この書き込みは同期しません。
3. **リーダーだけが読む:** 適用するときの役割がリーダーでなければ、`unanswered` を返して読みません。リーダーは、キーを指定した1件の読み取りなら、その場で読んで答えます。範囲の読み取りとクエリでは、ロックの中で RocksDB のスナップショット（`RocksReplica.view`）だけを取り、走査と WHERE の評価は別のスレッド（`scans`）で行います。Ratis は答えを待たずに次の項目を適用します。
4. **古い答えを使わない:** リーダーが替わった後の再送に、フォロワーだったときの `unanswered` が再送用キャッシュから返ることがあります。[GroupClient.kt](../../server/src/main/kotlin/kotoy/partition/GroupClient.kt) の `submit` は、それを受けると新しい要求として送り直します。

**守っている性質:** view はログのその位置の状態なので、走査が遅れても、その位置で読んだのと同じ値を返します。答えは確定の後なので、線形化可能です。

**一緒に読むテスト:** [PartitionStateMachineTest](../../server/src/test/kotlin/kotoy/partition/PartitionStateMachineTest.kt) の `aLogReadAnswersFromItsPlaceInTheLogAndOnlyTheMemberThatTookItReads` · [RocksReplicaTest](../../storage/src/test/kotlin/kotoy/storage/RocksReplicaTest.kt) の `aViewKeepsItsStateWhileAppliesGoOnAndTheReplicaClosesOnlyAfterIt`

## 変えてみる

小さい順に並べています。どれも `./gradlew check` で既存のテストが通ることを確かめてから終えます。`check` は Python の統合テストも含めて多くの JVM を起動し、数分かかります。変えている間は、関係するテストだけを動かします。

```sh
./gradlew :sql:test --tests 'kotoy.sql.QueryTest'                     # Kotlin のテストクラス1つ
./gradlew :server:test --tests 'kotoy.partition.DocumentPartitionTest.globalIsTheLowestAcknowledgement'   # テスト1つ
./gradlew :server:installDist && (cd python && python3 -m unittest test_operations.IndexTest)        # Python のテストクラス1つ
```

Python のテストは `kotoy` を `KOTOY_BIN`、`PATH`、リポジトリーの `server/build/install` の順に探すので、変えた Kotlin を試すときは先に `installDist` を実行します。`test_client.py` の `AccountTest` は、クラスの中の全テストで1つのアカウントを共有します。

### 演習 1: SQL に組み込み関数を足す

Cosmos DB の `LEFT(s, n)` と `RIGHT(s, n)`（文字列の先頭・末尾の n 文字）を足します。

- **変える場所:** [Parser.kt](../../sql/src/main/kotlin/kotoy/sql/Parser.kt) の `FUNCTIONS`（関数名と引数の数）と、[Eval.kt](../../sql/src/main/kotlin/kotoy/sql/Eval.kt) の `call`。
- **確かめ方:** [QueryTest](../../sql/src/test/kotlin/kotoy/sql/QueryTest.kt) にテストを足し、`./gradlew :sql:test` を実行します。[SQL クエリ](../guides/sql.md)の関数の表にも足します。
- **考えること:** 文字列でない引数や、負の n のときに何を返すか。評価は例外を投げない約束なので、`undefined`（`null`）を返す既存の関数にそろえます。

### 演習 2: クエリが読んだ件数を Python に返す

ドライバーはクエリの結果と一緒に、物理パーティションごとの読んだ件数（`scanned`）、使ったインデックス（`indexes`）、読んだ LSN と答えたメンバー（`partitions`・`members`）を返します。Python のクライアントはこれを捨てています。[ロードマップ](../roadmap.md#観察中で起きていることを利用者のコードから見る)の「クエリの診断情報」です。

- **変える場所:** [client.py](../../python/kotoydb/client.py) の `query_pages` と `QueryPage`。ドライバーの返す項目は[ドライバーのプロトコル](../reference/protocol.md)にあります。
- **確かめ方:** [test_operations.py](../../python/test_operations.py) の `IndexTest` は、コンソールの `POST /api/execute` で `scanned` を読んでいます。新しい属性で読むように書き換えて、`IndexTest` だけを動かします（[変えてみる](#変えてみる)の冒頭のコマンド）。[実験 8](labs.md#実験-8-インデックスと読む量) も、コンソールを使わずに書き直せます。
- **考えること:** 複数のページを読む `query_items` では、ページごとの値をどう見せるか。

### 演習 3: feed の削除を予想して確かめる

コードは変えません。`LocalAccount(..., feed_retention=10)` で2リージョンのアカウントを作り、osaka を止めたまま tokyo に100件書いてから osaka を戻します。osaka は追いつけるでしょうか。osaka を止めるには、[実験 4](labs.md#実験-4-bounded-staleness-の上限) と同じく `for m in account.members_of("osaka"): account.stop_node("osaka", m)` とします。

- **予想の手がかり:** [リージョン間の取り込み](#リージョン間の取り込み)の手順 7 と、`DocumentPartition.trim`。
- **確かめ方:** `client.status()` で osaka の `lsn` と、tokyo の `feedStart` を見ます。`LocalAccount` の既定は2パーティションなので、`status()` はパーティションごとの値を返します。

??? note "答え"
    追いつけます。`trim` が消すのは global 以下のエントリーだけで、global は最も遅いリージョンの ack を超えません。止まっている osaka の ack は進まないので、osaka がまだ取り込んでいないエントリーは消えません。`feedRetention` は、全リージョンが取り込んだ後に、どれだけ残すかを決めるだけです。

### 演習 4: Jepsen 風の検査に障害を足す

書き込みリージョン以外のリージョンを切り離す障害を足します。[ロードマップ](../roadmap.md#検証約束が守られていることを確かめる)の「障害の種類を増やす」の一部です。

- **変える場所:** [jepsen.py](../../python/kotoydb/jepsen.py) の `NEMESES` と `Nemesis._fault`。`partition` の分岐が書き込みリージョンを `account.isolate` で切り離しているので、それにならって書き込みリージョン以外を選びます。`Nemesis.__init__` は、`partition`・`skip`・`mixed` のときだけアカウントが `faults=True` かを確かめます。新しい障害もこの確認に加えます。`mixed` は決まった障害の中から選ぶので、新しい障害を `mixed` にも入れるかを決めます。
- **確かめ方:** `examples/jepsen.py --nemesis <新しい名前>` を各整合性レベルで動かし、フェイルオーバーが起きないこと、Strong と Bounded の書き込みが待たされることを確かめます。[test_jepsen.py](../../python/test_jepsen.py) に短い実行のテストを足します。

### 演習 5: Bounded staleness の T を検査する

検査器は、Bounded staleness の K（版の数）だけを見ています。T（秒）も検査します。

- **変える場所:** [jepsen.py](../../python/kotoydb/jepsen.py) の `Checker._bounded`。読み取りが返した版が、読み取りの開始より T 秒以上前に確定した版より古くないかを調べます。
- **確かめ方:** [test_jepsen.py](../../python/test_jepsen.py) の `CheckerTest` に、T を破る手作りの履歴と破らない履歴を足します。

### 演習 6: 履歴を比べずに取り消すと

戻ったリージョンは、自分と新しい書き込みリージョンの epoch の履歴を比べて、取り消す範囲を決めます（[epoch を飛ばしたリージョン](../architecture/multi-region.md#epoch-を飛ばしたリージョン)）。比べるのをやめると何が起きるかを、テストで確かめます。

- **壊してみる:** [DocumentPartition.kt](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt) の `startEpoch` で、`agreed(command.history, command.start)` を `minOf(head, command.start)` に置き換えます。新しい書き込みリージョンの開始位置より上だけを取り消す、素朴な規則です。
- **確かめ方:** `DocumentPartitionTest` を動かすと、`aRegionThatMissedAnEpochUndoesWhatThatEpochReplaced` と `aWriteRegionThatMissedAnEpochHasOthersUndoThatEpoch` の2つが失敗します。それぞれ、どのリージョンのどの LSN に、どの epoch の書き込みが残ったかを、テストの筋書きから説明してください。
- **考える:** 履歴のうち、両方が持つ最新の epoch だけを見れば足りるのはなぜでしょうか。

??? note "考え方"
    epoch ごとに書き込みリージョンは1つで、LSN を一度ずつ振ります。同じ LSN に同じ epoch のエントリーがあれば、同じ書き込みリージョンが振った同じ書き込みで、それより前もその書き込みリージョンのものと同じです。そのため、両方が持つ最新の epoch の終わり（短いほう）までは一致し、その先は一致しません。Raft で、同じ index・同じ term のエントリーがあればそこまでのログが一致する性質（Log Matching）と同じ考え方です。
