# プロセスを手で起動する

`kotoy start` を使わずに、メンバー・ゲートウェイ・コンソールを1つずつ `kotoy` コマンドで起動する手順です。プロセスの構成を確かめたいときや、メンバーを別々に管理したいときに使います。ふだんは [`kotoy start`](README.md) で足ります。

```mermaid
flowchart LR
    subgraph tokyo
        N1["kotoy node … tokyo 1"]
        N2["kotoy node … tokyo 2"]
        N3["kotoy node … tokyo 3"]
    end
    App["アプリ"] -- "JSON Lines<br/>（標準入出力）" --> G["kotoy gateway … tokyo"]
    G -- Raft の要求 --> tokyo
    B["ブラウザー"] -- HTTP --> C["kotoy console …"]
    C --> tokyo
```

## 1. topology.json を書く

アカウントの設定を1つのファイルに書きます。全プロセスが同じファイルを読みます。次は1リージョン・3メンバー・1パーティションの例です。

```json
{
  "writeRegion": "tokyo",
  "regions": ["tokyo"],
  "consistency": "session",
  "containers": {"orders": {"partitionKey": "/customerId"}},
  "partitions": [
    {"tokyo": {"group": "6f1c2d3e-0000-4000-8000-000000000001", "ports": [7101, 7102, 7103]}}
  ]
}
```

- **group:** Raft グループの UUID です。グループごとに別の値にします。
- **ports:** メンバーごとの待ち受けポートです。数がメンバー数になり、全グループで 1 か 3 にそろえます。
- **リージョンを増やす:** `regions` に名前を足し、各パーティションにそのリージョンのグループを足します。

全項目は [topology.json](../reference/topology.md) にあります。`kotoy start` や `LocalAccount` が書き出したファイルをそのまま使うこともできます。

## 2. メンバーを起動する

リージョン × メンバーごとに1プロセスを起動します。各プロセスは、全パーティションのグループに参加します。

```sh
kotoy=server/build/install/kotoy/bin/kotoy
$kotoy node topology.json ./data/tokyo/n1 tokyo 1 &
$kotoy node topology.json ./data/tokyo/n2 tokyo 2 &
$kotoy node topology.json ./data/tokyo/n3 tokyo 3 &
```

起動すると、標準出力に `{"ready":true,"region":"tokyo","member":1}` を1行出します。ディレクトリは、メンバーごとに別にします。再起動するときは同じディレクトリを渡すと、続きから再開します。

## 3. ゲートウェイから読み書きする

ゲートウェイは、標準入力から1行1つの JSON 要求を読み、標準出力に1行1つの結果を書きます。起動時に `{"ready":true}` を出します。

```sh
$kotoy gateway topology.json tokyo
```

```text
→ {"op":"ready","timeout_ms":30000}
← {"result":{"ready":true}}
→ {"op":"upsert","container":"orders","doc":{"id":"o1","customerId":"c1","total":30}}
← {"result":{"status":"ok","lsn":1,"items":[{"id":"o1","customerId":"c1","total":30,"_lsn":1,"_ts":1796677254223}],"session":{"0":1}}}
→ {"op":"query","container":"orders","query":"SELECT VALUE c.total FROM c"}
← {"result":{"items":[30],"partitionKey":null,"partitions":{"0":1},"members":{"0":1},"session":{"0":1}}}
→ {"op":"read","container":"orders","id":"nope"}
← {"error":"Expected string field partition_key"}
```

- **最初に `ready`:** メンバーの起動直後はリーダーがまだいません。`ready` は全グループにリーダーが立つまで待ちます。
- **要求の一覧:** [ゲートウェイのプロトコル](../reference/protocol.md)
- **Python から:** `Client("topology.json", "tokyo")` が同じゲートウェイを子プロセスとして起動します。

## 4. コンソールを開く

```sh
$kotoy console topology.json 8080
```

`http://127.0.0.1:8080/` を開きます。`127.0.0.1` だけで待ち受けます。この起動方法では、コンソールからメンバーを止める操作はできません。止めるには `kill`（強制終了）や `kill -STOP`（一時停止）を使います。[Web コンソール](console.md)

## 制約

- **同じホストで動かす前提です。** メンバーは `127.0.0.1` のポートで通信します。複数ホストへの配置、認証、通信の暗号化はありません。
- **構成は作成時に固定です。** パーティション数・リージョン・メンバー数を後から変える手段はありません。新しいディレクトリで作り直します。
