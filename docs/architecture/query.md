# クエリの実行

`query_items` の SQL は2段階で実行する。物理パーティションの各メンバーが WHERE で絞り込み、ゲートウェイが残りの処理（並べ替え、集計、射影、ページング）を受け持つ。構文と関数は [SQL クエリ](../guides/sql.md)にある。

## 1つのクエリの流れ

```mermaid
sequenceDiagram
    participant C as client
    participant G as gateway
    participant P0 as partition 0 のメンバー
    participant P1 as partition 1 のメンバー
    C->>G: query, parameters
    Note over G: Query.parse・パラメーターの検査<br/>問い合わせるパーティションを決める
    par パーティションごとに並列
        G->>P0: doc_read（prefix, query, parameters, limit）
        Note over P0: prefix の範囲を走査し<br/>WHERE を評価
        P0-->>G: 一致したアイテム
    and
        G->>P1: doc_read（同じ要求）
        Note over P1: prefix の範囲を走査し<br/>WHERE を評価
        P1-->>G: 一致したアイテム
    end
    Note over G: Query.finish<br/>集計あり: GROUP BY → 射影<br/>集計なし: ORDER BY → 射影<br/>→ DISTINCT → OFFSET/LIMIT → TOP
    G-->>C: items, partitions（番号: LSN）, members, partitionKey, session
```

- **メンバー側:** `DocumentPartition` が、論理パーティション（`コンテナー \0 パーティションキー \0`）かコンテナー全体（`コンテナー \0`）の範囲を RocksDB から読み、アイテムごとに JSON をパースして `Query.matches` を評価する。[DocumentPartition](../../server/src/main/kotlin/kotoy/partition/DocumentPartition.kt)
- **ゲートウェイ側:** 全パーティションから返ったアイテムをまとめ、`Query.finish` で結果の行を作る。[Gateway](../../server/src/main/kotlin/kotoy/gateway/Gateway.kt) · [Query](../../sql/src/main/kotlin/kotoy/sql/Query.kt)

## 対象パーティションの決め方

| 条件 | 問い合わせる物理パーティション | 走査する範囲 |
| --- | --- | --- |
| `partition_key="c1"` を渡す | `c1` が属する1つ | 論理パーティション `c1` |
| WHERE の最上位の AND に `c.customerId = "c1"` か `c.customerId = @pk` がある | 同上 | 同上 |
| それ以外（OR、IN、範囲条件、パーティションキー以外の条件だけ、など） | すべて | コンテナー全体 |

等値条件で絞るのは、値が文字列のときだけである。パーティションキーは文字列だからである。

## 整合性レベルはパーティションごと

各パーティションへの `doc_read` は、1件の読み取りと同じ経路を通る。Strong・Bounded ならログに載せて読み、Session・Prefix・Eventual ならメンバーの適用済み状態から読む（[読み取りの鮮度](raft.md#読み取りの鮮度)）。

- **パーティションごとの時点:** 結果の `partitions` は、パーティションごとにどの LSN の状態を読んだかを示す。パーティションをまたいで、同じ瞬間の状態を読む保証はない。パーティションをまたぐ取引がないので、Cosmos DB と同じ扱いになる。
- **評価の場所:** Strong・Bounded では、WHERE の評価がステートマシンの中（ログの適用）で動く。そのため、評価は例外を投げない。型が合わない比較や存在しないプロパティは `undefined` になり、条件を満たさないだけになる。

## 件数の上限を各パーティションに渡す

ORDER BY・集計（GROUP BY を含む）・DISTINCT がないとき、`OFFSET m LIMIT n` なら `m + n` 件、`TOP n` なら `n` 件を `limit` として各パーティションに渡す。メンバーは一致したアイテムがその件数に達したら評価をやめる。

ORDER BY などがあるときは、どのアイテムが上位に来るかを全件を見るまで決められないので、一致した全件を返す。

## 制約

- **インデックスはない:** WHERE の評価は、走査範囲のアイテムを1件ずつパースして行う。コンテナー全体のクエリは、アイテム数に比例して遅くなる。
- **走査はメモリに載せる:** メンバーは走査範囲を読み切ってから評価する。`limit` が減らすのは評価と転送の量で、RocksDB から読む量は変わらない。
- **ページングはない:** 結果はすべて1つの応答で返る。継続トークンはない。
- **ゲートウェイで全件を持つ:** ORDER BY・集計・DISTINCT は、一致した全件をゲートウェイのメモリに集めてから処理する。

測定値は[1リージョンの測定結果](../performance/single-region.md)にある。
