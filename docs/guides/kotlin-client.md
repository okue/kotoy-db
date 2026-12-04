# Kotlin クライアント

`kotoy.client.KotoyClient` は単一ノードのサーバーに TCP で接続する同期型の Kotlin/JVM クライアントです。Python の `KotoyDB.connect` と同じサーバーに接続すると、双方で同じデータを読み書きできます。

## Gradle から利用する

JDK 25 を使います。kotoy-db リポジトリ内のアプリでは `implementation(project(":client"))` を指定します。別の Gradle プロジェクトでは kotoy-db を隣にチェックアウトし、以下を追加します。

アプリの `settings.gradle.kts`

```kotlin
includeBuild("../kotoy-db") {
    dependencySubstitution {
        substitute(module("kotoy:client")).using(project(":client"))
    }
}
```

アプリの `build.gradle.kts`

```kotlin
dependencies {
    implementation("kotoy:client")
}
```

ここでの `kotoy:client` は、ローカルのソースを参照するために上で設定した名前です。依存ライブラリの解決には Maven Central を使います。

## 接続して書き込む

kotoy-db のルートで次を実行し、サーバーを起動したままにします。

```sh
./gradlew :cli:installDist
./cli/build/install/kotoy/bin/kotoy ./db serve 8765
```

```kotlin
import kotoy.client.KotoyClient

fun main() {
    KotoyClient.connect(8765).use { db ->
        val status = db.transaction {
            put("job/42", "queued")
            query("SELECT v FROM kv WHERE k = ?", listOf("job/42")).rows.single().single()
        }
        println(status) // queued
        println(db.scan("job/40", "job/49"))
    }
}
```

- `get` はキーが見つからなければ `null`、`scan` は両端を含むキー順のペアを返します。`delete` はキーを削除します。
- `query` は列名を `columns`、各行の値を `rows` に返します。SELECT と単一ノードの SQL DML に対応します。
- `transaction` は正常終了でコミットし、ブロック内の例外でロールバックします。ブロック中は同じ接続を他のスレッドが使用できません。
- サーバーが返す操作エラーは `KotoyException` です。通信が切れた場合は新しい接続を開いてください。コミット応答を失った場合は、再接続後に結果を確認します。

分散グループへの接続は Python の [ClusterDB](cluster.md) と [RangeDB](ranges.md) を参照してください。
