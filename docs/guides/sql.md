# SQL クエリ

`query_items` は、Azure Cosmos DB（NoSQL API）と同じ形の SQL で、1つのコンテナーのアイテムを検索します。どの構成でも同じです。

```python
orders.query_items(
    "SELECT c.id, c.total FROM c WHERE c.customerId = @pk AND c.total >= @min ORDER BY c.total DESC",
    parameters={"@pk": "c1", "@min": 10},
)
```

- **パラメーター:** `[{"name": "@min", "value": 10}]`（Azure SDK と同じ形）か `{"@min": 10}` で渡します。値を渡していないパラメーターがあるとエラーになります。
- **整合性:** `consistency=` で、読み取りと同じく、アカウントより弱いレベルを指定できます。各物理パーティションを、それぞれの LSN の時点で読みます。
- **結果:** JSON の値のリストです。`SELECT *` ならアイテムそのもの、`SELECT VALUE x` なら `x` の値、それ以外はオブジェクトです。

## 書ける構文

```text
SELECT [DISTINCT] [TOP n] { * | VALUE 式 | 式 [AS 名前], ... }
FROM コンテナー名 [[AS] 別名]
[WHERE 条件]
[GROUP BY 式, ...]
[ORDER BY 式 [ASC|DESC], ...]
[OFFSET m LIMIT n]
```

- **別名:** `FROM c` の `c` がアイテムを指します。`FROM orders o` なら `o` です。プロパティーは `c.address.city`、`c["total"]`、`c.tags[0]` のように別名から書きます。
- **SELECT の列名:** `c.total` は `total` になります。式には `AS` で名前を付けます。付けない式は `$1`、`$2` … になります。
- **ORDER BY と GROUP BY:** 同時には使えません。
- **集計:** `COUNT`、`SUM`、`AVG`、`MIN`、`MAX`。GROUP BY がなければ全体で1行を返します。0件なら `COUNT` は 0 です。

| 種類 | 書けるもの |
| --- | --- |
| 値 | 文字列（`'a'` か `"a"`）、数値、`true`、`false`、`null`、`undefined`、配列 `[1, 2]`、オブジェクト `{"k": c.id}`、パラメーター `@name` |
| 演算子 | `+ - * / %`、文字列連結 `\|\|`、`= != <> < <= > >=`、`AND OR NOT`、`IN (...)`、`BETWEEN a AND b`、`LIKE`（`%` と `_`） |
| 型の判定 | `IS_DEFINED`、`IS_NULL`、`IS_STRING`、`IS_NUMBER`、`IS_BOOL`、`IS_ARRAY`、`IS_OBJECT` |
| 文字列 | `LOWER`、`UPPER`、`TRIM`、`LENGTH`、`CONCAT`、`CONTAINS`、`STARTSWITH`、`ENDSWITH`（3つ目の引数 `true` で大文字小文字を区別しない）、`INDEX_OF`、`SUBSTRING(s, 開始, 長さ)`、`REPLACE`、`TOSTRING` |
| 数値 | `ABS`、`CEILING`、`FLOOR`、`ROUND` |
| 配列・条件 | `ARRAY_CONTAINS(配列, 値[, 部分一致])`、`ARRAY_LENGTH`、`IIF(条件, 真のとき, 偽のとき)` |

`JOIN`、サブクエリ、ユーザー定義関数、ページング用の continuation token はありません。

## undefined と null

Cosmos DB と同じく、プロパティーがないことを `undefined`、値が `null` であることと区別します。

| 式 | `{"id":"a"}` のとき | `{"id":"a","x":null}` のとき |
| --- | --- | --- |
| `c.x` | undefined | null |
| `IS_DEFINED(c.x)` | false | true |
| `IS_NULL(c.x)` | false | true |
| `c.x = null` | undefined（WHERE では除外） | true |

- **WHERE:** 条件が `true` のアイテムだけを返します。`false` と `undefined` は除外します。
- **比較:** `undefined` が混ざる比較は `undefined` です。型の違う値の `=` は `false`、`<` などは `undefined` です。`1 = 1.0` は `true` です。
- **論理演算:** `false AND undefined` は `false`、`true OR undefined` は `true`。それ以外で `undefined` が混ざると `undefined` です。
- **SELECT:** 値が `undefined` のプロパティーは出力に含めません。`SELECT VALUE` で `undefined` になったアイテムは結果から除きます。
- **ORDER BY:** 型の順（undefined < null < 真偽値 < 数値 < 文字列 < 配列 < オブジェクト）で並べ、同じ型の中で値を比べます。

## どのパーティションに問い合わせるか

| WHERE と引数 | 問い合わせる範囲 |
| --- | --- |
| `partition_key=` を渡す | その論理パーティションだけ |
| WHERE の最上位の AND に、パーティションキーの等値条件がある（`c.customerId = @pk` など） | その論理パーティションだけ |
| それ以外 | 全物理パーティションに並列で問い合わせ、結果をまとめる |

`OR` でつないだ等値条件（`c.customerId = 'a' OR c.customerId = 'b'`）は、全物理パーティションへの問い合わせになります。[クエリの実行](../architecture/query.md)

## インデックスで読むアイテムを絞る

`topology.json` の `containers.<name>.indexes`（`kotoy start --indexes /status,/total`）に宣言したパスには、セカンダリインデックスができます。WHERE の最上位の AND に、そのパスと定数の `=`・`IN`・`<`・`<=`・`>`・`>=`・`BETWEEN` があれば、各パーティションはインデックスが指すアイテムだけを読みます。読んだアイテムには WHERE 全体を評価するので、結果はインデックスを使わないときと同じです。

それ以外の条件（宣言していないパス、`OR`、関数など）では、問い合わせた範囲のアイテムをすべて読み、1件ずつ WHERE を評価します。2,000件の全件検索で、p50 は standalone で約 5 ms でした（[測定結果](../performance/single-region.md)）。使ったインデックスと読んだアイテムの数は、ドライバーの応答の `indexes`・`scanned` と、コンソールのクエリページの「統計とルーティング」に出ます。[セカンダリインデックス](../architecture/query.md#セカンダリインデックス)

## 制約

- **インデックスは宣言したパスだけです。** 複合インデックスはなく、ORDER BY にもインデックスを使いません。
- **結果は1回の応答で全部返します。** 大きな結果をページに分けて受け取る手段はありません。
- **ORDER BY・集計・DISTINCT は、ドライバーがメモリー上で処理します。** 対象の全件がドライバーに集まります。
