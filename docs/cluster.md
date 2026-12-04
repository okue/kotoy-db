# Raft グループの利用ガイド

`ClusterDB` は1グループ内の3メンバーで同じキー空間を複製します。以下は信頼された同一ホスト上で実行する例です。Python の利用には Python 3.9 以降と `python3 -m pip install -e ./python` が必要です。

## 固定3ノードの起動と状態確認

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

## 分散 KVS の操作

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

## 分散 Python セッション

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
