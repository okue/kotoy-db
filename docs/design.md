# kotoy-db の設計

## モジュール構成

矢印は本番コードの Gradle プロジェクト依存を示す。CLI と Raft ノードの起動時に RocksDB 実装を選ぶ。SQL のテストでは実際の RocksDB を使う。

```mermaid
flowchart LR
    cli[cli] --> sql[sql]
    raft[raft] --> sql
    cli --> storage[storage / RocksDB]
    raft --> storage
    storage --> api[storage-api]
    sql --> api
```

| 変更したいこと | 主に扱う場所 | 守る契約 |
| --- | --- | --- |
| エンジンの追加 | 単一ノードは `StorageEngine` と `DatabaseStore`、複製は `ReplicatedStateMachine` を実装する | キー順・両端を含む走査・取引の原子性。複製ではログ位置と更新の同時永続化、チェックポイントからの再開も必要 |
| SQL のプラン・pushdown | `sql` の `SqlSession` と Calcite アダプター | SELECT は `KeyValueReader`、DML は `KeyValueStore` を使う。エンジン固有の型は SQL に渡さない |
| クライアント通信 | 単一ノードは `cli` の `DatabaseSession`、Python は `_transport.py` | セッションごとの操作順と切断時の終了処理を保つ |
| 範囲分割・分散取引 | `raft.range` の `RangeDatabase` | グループごとの順序付き読み取り・ページ走査・原子的な比較更新を `RangeGroup` が提供する。読んだ結果はカタログの再検証後に返す |

`RangeSession` は要求を解釈して SQL を実行する。範囲をまたぐ SELECT では、文全体を `RangeDatabase.consistentRead` の中で評価する。カタログが変わると文を再実行するため、このコールバックは読み取り専用とする。分割の移動順序、2相コミットの決定、再試行を引き継ぐ条件は範囲分割の設計にまとめた。[範囲分割と複数グループの取引](ranges.md)

### モジュール変更時の互換性

- `sql` の公開クラス `KeyValueTable` は Calcite の `FilterableTable` を実装する。この型を使う Kotlin 呼び出し元には Calcite が必要なので、Gradle では Calcite を API 依存にしている。
- 範囲取引の `Catalog`、`Operation`、参加者の準備レコードは再起動後に JSON から復元する。フィールド名を変える場合は、既存カタログと進行中の取引も新しい実装で読めるようにする必要がある。復旧の検証箇所は [RangeRecoveryTest](../raft/src/test/kotlin/kotoy/raft/range/RangeRecoveryTest.kt) にある。

## 単一ノードの保存形式

CLI、Python、サーバーは RocksDB を使う。DB ディレクトリ直下の `kotoy-rocks-v1/` が kotoy のキーエンコードを識別し、その内部のファイルは RocksDB が管理する。新規作成には空のディレクトリを指定する。既存 DB を開くときは RocksDB の CURRENT を確認する。

## 読み書きと復旧

入力は有効な UTF-8 でキー64 KiB、値16 MiBまで。範囲検索の両端にも同じキー上限を適用する。値は UTF-8、キーは BOM なし UTF-16BE で保存する。RocksDB の符号なしバイト順が JVM の文字列順と一致するため、get は直接 lookup、両端を含む scan は下限から seek して上限まで走査する。scan の結果は現在メモリに展開する。WAL、flush、SSTable、compaction と再オープン時の復旧は RocksDB が担当する。

### キー順の上位 N 件

`SELECT k, v FROM kv ORDER BY k [ASC|DESC] LIMIT n` は専用の範囲走査に変換する。オプションの範囲は文字列パラメータによる `WHERE k BETWEEN ? AND ?` または `WHERE k >= ? AND k <= ?` で、さらに `AND v = ?` を指定できる。他の式・投影・並び順は Calcite が処理する。

昇順は RocksDB の seek/next、降順は seekForPrev/prev を使用する。取引内の変更も同じ範囲・方向のイテレータで走査し、キーが重なれば取引側を採用する。削除を除外し、値の条件に合う行を n 件返した時点で停止する。条件が選択的な場合や多数の削除がある場合は、結果件数より多くのキーを調べる。返却する行だけを保持し、ロックを解放する前にイテレータを閉じる。

## トランザクション

自動コミットの更新は同期 WAL で永続化する。明示的な取引はストア全体の再入可能ロックを保持し、同じキーへの最終変更をセッションの所有スレッドから get と scan に重ねる。各更新時に、保留するキーごとの最終変更（UTF-8 のキー長と値長、管理用の8バイト）の合計を検査する。64 MiB を超える操作はエラーになり、それまでの変更は取引内に残る。コミット時に単一の同期 WriteBatch を書く。rollback と未コミットでの切断は保留中の変更を破棄する。成功応答前に接続を失った場合、呼び出し側ではコミット結果が不明になることがある。

## クライアント通信とセッション

サーバーの `DatabaseSession` は KVS 操作、SQL 実行、トランザクションの開始・終了を提供する。現在の `JsonLinesSession` は入力をこれらの操作に変換し、結果やエラーを JSON で返す。TCP と標準入出力は同じアダプターを使う。

通信方式を追加する場合は、論理セッションごとに `DatabaseSession` を作り、その操作と終了処理を同じ所有スレッドで順に実行する。切断時はセッションを閉じて未確定の変更をロールバックする。この契約はストレージのトランザクションがスレッド所有のロックを使うために必要となる。

Python の `KotoyDB` は操作とトランザクション単位の排他制御を担当し、接続・要求送信・応答の復号・切断を内部のトランスポートに委譲する。

### ストレージと SQL の境界

CLI の入口がエンジンを1回選ぶ。起動とチェックポイントコマンドは `StorageEngine.open` を呼び、返された `DatabaseStore` の寿命を管理する。エンジンを追加する際は open の新規作成可否、チェックポイント、close と KVS の契約を実装する。現在の選択は RocksDB で、実行時のエンジン選択オプションは未提供。セッションは読み書き可能なストアを受け取り、SQL の表には読み取りインターフェースを渡す。条件付き更新の原子性、キー順と範囲の両端を含むこと、トランザクションの所有権はこの境界の契約となる。flush と compaction は RocksDB が管理する。

Calcite の SELECT は実行開始から結果の読み出し完了まで、ストレージの `consistentRead` 内で同じ状態を読む。RocksDB 実装はこの間ストアのロックを保持し、並行する他の接続の読み書きは待機する。専用の上位 N 件検索は1回の `orderedScan` 内で完結する。

SQL の接続・バインド・結果変換は `sql` モジュールの `SqlSession` が担当する。クライアント接続ごとにそのインスタンスを持ち、JDBC 接続は初回の JDBC クエリで開く。

## 複製ログの適用

KVS・SQL の自動コミットと明示的な取引は、キーごとの最終値を `MutationBatch` にまとめる。キー順は JVM の文字列順で、空文字は値、null は削除として扱う。同じ取引での上書きは最後の値に集約し、ロールバックではバッチを書かない。単一ノードとレプリカはこのバッチを同じ処理で RocksDB の更新に変換する。

`ReplicatedStateMachine.apply(index, batch)` は、呼び出し元が確定済みと判断した1グループのログを適用する。初期位置は 0。次の位置だけを受理し、飛び番はエラー、適用済み位置は変更を加えず false を返す。空バッチでも位置は進む。同じ位置には同じ確定ログが対応することを呼び出し元が保証する。

`RocksReplica.open` は専用ディレクトリを開く。ユーザーデータは既定の column family、適用位置は `kotoy-replication-v1` column family に8バイトのビッグエンディアン整数で保存する。同期 WAL を使う1回の WriteBatch で両方を確定する。既存の単一ノード DB のディレクトリ形式は従来どおり。分散ノードは確定したログをこのレプリカへ適用する。通常の kotoy CLI と Python の TCP セッションは単一ノードに接続する。

### 応答喪失後の再送

要求付きのログには、論理操作ごとに一意な UUID と、その操作の応答文字列を含める。同じグループでの再送は最初の UUID を引き継ぐ。`applyRequest` は初回のデータ変更・適用位置・応答を同じ WriteBatch に保存する。別のログ位置に再送が載った場合は適用位置だけ進め、初回の位置と応答を返す。あとから他の要求で書き換えた値も保持される。適用済み位置の再生と、飛び番の拒否は要求付きでも同じ順序規則に従う。

記録は再起動後も `receipt` で照会できる。UUID の使い回しは最初の操作の再送として扱う。分散 CLI の更新はこの仕組みを使い、記録は要求数に応じて増える。スナップショットにも記録を含める。保持期間を導入するときはクライアントの再送期限を定義する。

### 読み取り整合性の設計

分散版の書き込みはすべて同じ過半数コミットを使い、読み取り先と必要な適用位置をモードごとに変える。下表は単一グループの読み取り保証。明示的な取引はリーダーで既存の Serializable 契約を維持し、モード選択は自動コミットの KVS 読み取りと SELECT に適用する。

| モード | 読み取り条件 | 遅延・分断時の挙動 |
| --- | --- | --- |
| Strong（既定） | 点読み取り要求を過半数で確定し、リーダーがその位置で値を読む | 確認・適用が期限内に終わらなければ失敗 |
| Session | クライアントが同じグループで観測した最大位置以上のレプリカから読む。書き込み応答と読み取り応答の両方で位置を更新する | 追従を待つか別ノードへ転送し、期限を超えたら失敗 |
| Eventual | 選んだレプリカがローカルに適用済みの状態を読む | 遅れた値や、別ノードでまだ見えていないキーの欠落を許容。追従後は収束する |

現在の `readAtLeast(key, minimumIndex)` は1グループ内の点読み取り用で、値とその適用位置を一緒に返す。レプリカの遅延とキーの欠落は呼び出し側で区別できる。Python セッションは1つのグループ UUID に固定し、接続を閉じるまで位置を保持する。

### 固定3ノードの起動と状態確認

`raft` モジュールは Apache Ratis で選挙とログ複製を行う。各メンバーは同一マシンのループバックアドレスを使い、任期・投票・ログを専用ディレクトリに保存する。初回は空のディレクトリを指定する。再起動時は同じグループ UUID・メンバー番号・ポート順を使う。分散 KVS のログを確定順に各メンバーの replica ディレクトリへ適用する。分散 Python セッションは SQL SELECT と複数キーの KVS 取引を提供する。SQL DML は単一ノードで利用できる。

`./gradlew :raft:installDist` でビルドする。リポジトリ直下の3つの端末で次のコマンドを1行ずつ実行する。グループ UUID はクラスタごとに1つ生成し、全メンバーで共有する。以下の UUID は起動例。

```sh
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-n1 a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f 1 7911 7912 7913
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-n2 a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f 2 7911 7912 7913
raft/build/install/kotoy-raft/bin/kotoy-raft ./raft-n3 a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f 3 7911 7912 7913
```

別の端末から役割と確定ログの位置・任期を確認する。次の例はメンバー1に問い合わせる。

```sh
raft/build/install/kotoy-raft/bin/kotoy-raft --status a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f 1 7911 7912 7913
```

リーダーの端末で Ctrl-C を押すと、残る2台が再選挙する。停止した端末で元の起動コマンドを再実行すると、同じメンバーが保存済みログを開いて追従する。

### 分散 KVS の操作

起動例と同じグループ・ポートを使用する。メンバー番号は最初に接続する候補。更新ごとに新しい要求 UUID を生成し、タイムアウトなどで成否が不明なときは同じ UUID で同じ操作を再送する。

```sh
raft=raft/build/install/kotoy-raft/bin/kotoy-raft
group=a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f
request=$(uuidgen)
"$raft" --put "$group" 1 7911 7912 7913 "$request" job/42 完了
"$raft" --get "$group" 1 7911 7912 7913 job/42
"$raft" --delete "$group" 1 7911 7912 7913 "$(uuidgen)" job/42
```

put と delete は初回適用位置と結果、get は読み取った位置と値を JSON で返す。欠落キーの値は null。応答位置はレプリカの1始まりの番号で、Ratis の0始まりのログ位置に1を加えたもの。内部の構成変更なども位置に含む。分散 CLI の1要求は JSON エンコード後で最大512 KiB。

Strong get は読み取り要求自体を Raft ログで確定し、その位置で値を読み取る。リーダーは確定エントリのローカル適用が終わると応答する。これにより、リーダー交代後も成功済みの更新が見え、1台しか到達できないときは get・更新とも成功を返せない。読み取りごとに合意と永続化のコストがかかる。読み取り専用 API への切り替え時にも、少数派が成功を返さないことを統合テストで確認する。

### 分散 Python セッション

`ClusterDB` は同じグループ専用の JVM クライアントを1つ起動する。`with` の間は Raft 接続と観測済み位置を再利用する。`KOTOY_RAFT_BIN` で配布 CLI の場所を指定できる。

```python
from uuid import uuid4
from kotoydb.cluster import ClusterDB

group = "a6ffaa19-2eb1-4011-a7ef-b8c4a290f45f"
with ClusterDB(group, [7911, 7912, 7913]) as db:
    request = uuid4()
    with db.transaction(request_id=request) as tx:
        tx.put("job/42", "完了")
        tx.delete("queue/42")
    print(db.receipt(request))
    print(db.get("job/42", consistency="session", member=2))
    print(db.query("SELECT k, v FROM kv ORDER BY k LIMIT 5",
                   consistency="eventual", member=3))
```

取引は点読み取りと複数キーの更新に対応する。開始時に過半数で任期を取得し、Python 側で初回に読んだ値と保留中の更新を保持する。コミット時は1件の Raft エントリで任期と全読み取り値を照合する。一致すれば全変更を同時に適用し、異なる場合は空バッチと中止理由（`term_changed` または `conflict`）を保存する。要求 UUID で初回の結果を引けるため、成功応答を受け取れなかった場合も確認できる。ブロック内の例外は保留中の更新を破棄する。範囲読み取りを含む取引は複数グループ用の RangeDB で提供する。[範囲取引の設計](ranges.md)

自動コミットの get と SQL SELECT は `strong`（既定）、`session`、`eventual` を選べる。Strong SELECT は最初にログで読み取り位置を確定し、指定メンバーがその位置以上を適用してから文全体を実行する。Session は同じ接続で観測した最大位置を引き継ぐ。指定ノードが遅れている間は再試行し、追従待ちの期限でエラーを返す。Eventual は指定ノードの適用済み状態を読む。各モードで、1つの SELECT 内の全読み取りは単一の状態を参照する。

### 遅延メンバーへのスナップショット転送

`kotoy-raft --snapshot GROUP_UUID MEMBER PORT1 PORT2 PORT3` は指定したメンバーにスナップショットを作成し、Ratis のログ位置を返す。アーカイブにはグループ UUID、任期、ログ位置と RocksDB のチェックポイントを格納する。要求の応答記録もチェックポイントに含まれる。作成中のアーカイブは一時ディレクトリに置き、完成後に公開する。

ログ切り詰めにより追従できなくなったメンバーへは Ratis がスナップショットを転送する。受信側はチェックサム・グループ・任期・位置を検証し、新しいディレクトリでチェックポイントを開く。復元済みの適用位置を確認後、使用するディレクトリを指すファイルを原子的に切り替える。以降のログは通常の適用経路で再生する。
