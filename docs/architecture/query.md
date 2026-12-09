# クエリの実行

`query_items` の SQL は2段階で実行する。物理パーティションの各メンバーが WHERE で絞り込み、ドライバーが残りの処理（並べ替え、集計、射影、OFFSET/LIMIT）を受け持つ。構文と関数は [SQL クエリ](../guides/sql.md)にある。

## 1つのクエリの流れ

```mermaid
sequenceDiagram
    participant C as client
    participant G as driver
    participant P0 as partition 0 のメンバー
    participant P1 as partition 1 のメンバー
    C->>G: query, parameters
    Note over G: Query.parse・パラメーターの検査<br/>問い合わせるパーティションを決める
    par パーティションごとに並列
        G->>P0: doc_read（prefix, query, parameters, limit）
        Note over P0: prefix の範囲かインデックスを走査し<br/>WHERE を評価
        P0-->>G: 一致したアイテム
    and
        G->>P1: doc_read（同じ要求）
        Note over P1: prefix の範囲かインデックスを走査し<br/>WHERE を評価
        P1-->>G: 一致したアイテム
    end
    Note over G: Query.finish<br/>集計あり: GROUP BY → 射影<br/>集計なし: ORDER BY → 射影<br/>→ DISTINCT → OFFSET/LIMIT → TOP
    G-->>C: items, partitions（番号: LSN）, members, indexes, scanned, partitionKey, session
```

- **メンバー側:** `DocumentPartition` が、論理パーティション（`コンテナー \0 パーティションキー \0`）かコンテナー全体（`コンテナー \0`）の範囲のアイテムを読み、アイテムごとに JSON をパースして `Query.matches` を評価する。WHERE に[インデックス](#セカンダリインデックス)のあるパスの条件があるときは、インデックスが指すアイテムだけを読む。[DocumentPartition](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt)
- **ドライバー側:** 全パーティションから返ったアイテムをまとめ、`Query.finish` で結果の行を作る。[Driver](../../server/src/main/kotlin/kotoy/driver/Driver.kt) · [Query](../../sql/src/main/kotlin/kotoy/sql/Query.kt)

## SQL の処理系

SQL の字句解析・構文解析・評価は、`sql` モジュールに Kotlin で実装している。Apache Calcite などのクエリエンジンは使っておらず、依存は JSON の値を表す Jackson だけである。メンバーとドライバーが同じ `Query` を使う。

| 段階 | 実装 | 内容 |
| --- | --- | --- |
| 字句解析 | `Parser.kt` の `tokenize` | 識別子・数値・文字列・`@パラメーター`・記号に分ける。`--` から行末までのコメントは読み飛ばす |
| 構文解析 | `Parser`（再帰下降） | `OR` → `AND` → `NOT` → 比較 → 加減と連結 → 乗除 → 単項 → `.x`・`[0]` → 基本要素の順に下り、構文木（`Expr`）を作る。入れ子の深さに上限があり、深いクエリでスタックがあふれない |
| 評価 | `Eval.kt` の `eval` | 構文木を、1件のアイテム（Jackson の `JsonNode`）に対して再帰的にたどって値を求める。`undefined` は Kotlin の `null` で表す |
| 絞り込み | `Query.matches` | WHERE が `true` になるかを判定する。メンバーで動く |
| 仕上げ | `Query.finish` | GROUP BY と集計、ORDER BY、射影、DISTINCT、OFFSET/LIMIT、TOP を、この順に行う。ドライバーで動く |
| 条件の取り出し | `Query.equality`・`Query.indexRanges` | WHERE の最上位の AND から、パスと定数の条件を取り出す。パーティションキーでの絞り込みとインデックスの範囲に使う |

たとえば `WHERE c.total > 10 AND c.status = 'paid'` は、次の構文木になる。

```text
Binary(AND,
  Binary(>, Member(Doc, Literal("total")), Literal(10)),
  Binary(=, Member(Doc, Literal("status")), Literal("paid")))
```

`{"id": "o2", "status": "paid"}` に対して評価すると、`c.total` は `undefined`、`undefined > 10` も `undefined` になり、`AND` の結果も `undefined` なので WHERE はこのアイテムを除く。型が合わない演算も、例外を投げずに `undefined` を返す。Strong・Bounded の読み取りでは評価がステートマシンの中（ログの適用）で動くので、例外を投げるとログの適用が止まってしまうためである。

- **実行計画はない:** 処理の順は上の表で固定で、コストに基づく計画の選択はない。インデックスも「等値の条件を範囲より優先する」という規則だけで選ぶ。
- **値の比較:** 等値・大小・並べ替え・GROUP BY のキーは、Cosmos DB の規則（型の順、`1 = 1.0`、`undefined` の扱い）に合わせて `Eval.kt` で定義している。規則は [undefined と null](../guides/sql.md#undefined-と-null) にある。

## 対象パーティションの決め方

| 条件 | 問い合わせる物理パーティション | 走査する範囲 |
| --- | --- | --- |
| `partition_key="c1"` を渡す | `c1` が属する1つ | 論理パーティション `c1` |
| WHERE の最上位の AND に `c.customerId = "c1"` か `c.customerId = @pk` がある | 同上 | 同上 |
| それ以外（OR、IN、範囲条件、パーティションキー以外の条件だけ、など） | すべて | コンテナー全体 |

パーティションキーは文字列なので、等値条件で絞るのは値が文字列のときだけである。

## セカンダリインデックス

コンテナーごとに、インデックスを作るパスを `topology.json` の `containers.<name>.indexes`（`kotoy start --indexes /status,/total`）で宣言する。Cosmos DB の既定（全パスに自動でインデックスを作る）と違い、宣言したパスにだけ作る。

- **エントリー:** アイテムが宣言したパスに値を持つと、`コンテナー \0 パス \0 値 \0 アイテムのキー` を `kotoy-replication-v1` column family（先頭バイト `0x03`）に置く。アイテムの変更と同じ WriteBatch で更新するので、アイテムとずれない。[IndexKeys](../../server/src/main/kotlin/kotoy/partition/IndexKeys.kt)
- **値の並び:** 型の順は `null` < 真偽値 < 数値 < 文字列で、Cosmos DB と同じ。数値は大小の順に並ぶ 16 進表記で、文字列は先頭 256 文字で保存する。配列・オブジェクトの値と、値のないパスはインデックスに載せない。
- **使える条件:** WHERE の最上位の AND にある、定数（リテラルかパラメーター）との `=`、`IN`、`<`、`<=`、`>`、`>=`、`BETWEEN`。範囲の両端は同じ型であること。複数のパスが使えるときは、等値の条件を範囲より優先する。[Query.indexRanges](../../sql/src/main/kotlin/kotoy/sql/Query.kt)
- **WHERE の再評価:** インデックスの範囲は、条件を満たすアイテムを必ず含む（長い文字列の比較などで余分も含む）。引いたアイテムには WHERE を評価し直す。
- **結果:** `indexes` はパーティションごとに使ったパス（使わなければ `null`）、`scanned` は読んだアイテムの数。コンソールの「クエリ」の「統計とルーティング」に出る。
- **定義の変更:** メンバーは起動時とスナップショットの復元時に、宣言とインデックスの定義を比べ、違えば作り直す。

```text
SELECT * FROM c WHERE c.status = 'open' AND c.total > 100
  /status = 'open'   → 等値。これを使う
  /total  > 100      → 範囲。使える条件だが、等値を優先する
  → /status のエントリー 'open' だけを読み、各アイテムで total > 100 を確かめる
```

## 整合性レベルはパーティションごと

各パーティションへの `doc_read` は、1件の読み取りと同じ経路を通る。Strong・Bounded ならログに載せて読み、Session・Prefix・Eventual ならメンバーの適用済み状態から読む（[読み取りの鮮度](raft.md#読み取りの鮮度)）。

- **パーティションごとの時点:** 結果の `partitions` は、パーティションごとにどの LSN の状態を読んだかを示す。パーティションをまたいで、同じ瞬間の状態を読む保証はない。パーティションをまたぐトランザクションがないので、1つのトランザクションの書き込みが一部のパーティションにだけ見えることはない。Cosmos DB と同じ扱いである。
- **評価の場所:** Strong・Bounded では、WHERE の評価がステートマシンの中（ログの適用）で動く。評価は例外を投げないので、型が合わない比較や存在しないプロパティーは `undefined` になり、条件を満たさないだけになる（[SQL の処理系](#sql-の処理系)）。

## 件数の上限を各パーティションに渡す

ORDER BY・集計（GROUP BY を含む）・DISTINCT がないとき、`OFFSET m LIMIT n` なら `m + n` 件、`TOP n` なら `n` 件を `limit` として各パーティションに渡す。メンバーは一致したアイテムがその件数に達したら評価をやめる。

ORDER BY などがあるときは、どのアイテムが上位に来るかを全件を見るまで決められないので、一致した全件を返す。

## 制約

- **インデックスは宣言したパスだけ:** それ以外の条件では、走査範囲のアイテムを1件ずつパースして評価する。コンテナー全体のクエリは、アイテム数に比例して遅くなる。OR・関数・パス同士の比較はインデックスを使わない。複合インデックスと ORDER BY へのインデックスの利用はない。
- **走査はメモリーに載せる:** メンバーは走査範囲（インデックスを使うときは引いたアイテム）を読み切ってから評価する。`limit` が減らすのは評価と転送の量で、RocksDB から読む量は変わらない。
- **ページングはない:** 結果はすべて1つの応答で返る。継続トークンはない。
- **ドライバーで全件を持つ:** ORDER BY・集計・DISTINCT は、一致した全件をドライバーのメモリーに集めてから処理する。

測定値は[1リージョンの測定結果](../performance/single-region.md)にある。
