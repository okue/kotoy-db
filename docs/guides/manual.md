# プロセスを手で起動する

コントロールプレーンを使わずに、メンバー・ドライバー・コンソールを1つずつ `kotoy` コマンドで起動する手順です。全プロセスに、1台のマシンにある同じ `topology.json` を読ませます。プロセスの構成を確かめたいときに使います。フェイルオーバーとメンバーの変更はできないので、ふだんは[ホストに置いて起動する](README.md)手順か、1台のマシンなら [`kotoy start`](single-host.md) を使います。

```mermaid
flowchart LR
    subgraph tokyo
        N1["kotoy node … tokyo 1"]
        N2["kotoy node … tokyo 2"]
        N3["kotoy node … tokyo 3"]
    end
    App["アプリ"] -- "JSON Lines<br/>（標準入出力）" --> G["kotoy driver … tokyo"]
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
    {"tokyo": {"group": "6f1c2d3e-0000-4000-8000-000000000001",
               "members": {"1": "127.0.0.1:7101", "2": "127.0.0.1:7102", "3": "127.0.0.1:7103"}}}
  ]
}
```

- **group:** Raft グループの UUID です。グループごとに別の値にします。
- **members:** メンバー番号 → 待ち受けるアドレス（`ホスト:ポート`）です。同じリージョンのグループは、全パーティションで同じメンバー番号にそろえます。パーティションを増やしたら、メンバーごとに別のポートを割り当てます。
- **リージョンを増やす:** `regions` に名前を足し、各パーティションにそのリージョンのグループを足します。
- **ポート:** 7101〜7103 や、後で使う 8080 が使用中なら、別の番号にします。コンソールの `--listen 0` は、空いているポートを選んで出力に示します。

全項目は [topology.json](../reference/topology.md) にあります。`kotoy start` や `LocalAccount` が書き出したファイルをそのまま使うこともできます。

## 2. メンバーを起動する

リージョン × メンバーごとに1プロセスを起動します。各プロセスは、全パーティションのグループに参加します。

```sh
kotoy=server/build/install/kotoy/bin/kotoy
$kotoy node topology.json ./data/tokyo/n1 tokyo 1 &
$kotoy node topology.json ./data/tokyo/n2 tokyo 2 &
$kotoy node topology.json ./data/tokyo/n3 tokyo 3 &
```

起動すると、標準出力に `{"ready":true,"region":"tokyo","member":1,"host":"127.0.0.1"}` を1行出します。ディレクトリーは、メンバーごとに別にします。再起動するときは同じディレクトリーを渡すと、続きから再開します。

## 3. ドライバーから読み書きする

ドライバーは、標準入力から1行1つの JSON 要求を読み、標準出力に1行1つの結果を書きます。起動時に `{"ready":true}` を出します。

```sh
$kotoy driver topology.json tokyo
```

```text
→ {"op":"ready","timeout_ms":30000}
← {"result":{"ready":true}}
→ {"op":"upsert","container":"orders","doc":{"id":"o1","customerId":"c1","total":30}}
← {"result":{"status":"ok","lsn":1,"epoch":0,"items":[{"id":"o1","customerId":"c1","total":30,"_lsn":1,"_ts":1796677254223}],"session":{"0":{"epoch":0,"lsn":1}}}}
→ {"op":"query","container":"orders","query":"SELECT VALUE c.total FROM c"}
← {"result":{"items":[30],"continuation":null,"partitionKey":null,"partitions":{"0":1},"members":{"0":1},"indexes":{"0":null},"scanned":{"0":1},"requests":{"0":1},"session":{"0":{"epoch":0,"lsn":1}}}}
→ {"op":"read","container":"orders","id":"nope"}
← {"error":"Expected string field partition_key"}
```

- **最初に `ready`:** メンバーの起動直後はリーダーがまだいません。`ready` は全グループにリーダーが立つまで待ちます。
- **要求の一覧:** [ドライバーのプロトコル](../reference/protocol.md)
- **Python から:** `Client("topology.json", "tokyo")` が同じドライバーを子プロセスとして起動します。

## 4. コンソールを開く

```sh
$kotoy console topology.json --listen 8080
```

`http://127.0.0.1:8080/` を開きます。この起動方法では、コンソールからメンバーを止める操作はできません。止めるには `kill`（強制終了）や `kill -STOP`（一時停止）を使います。[Web コンソール](console.md)

## 制約

- **1台のマシンで動かします。** 全プロセスが同じ `topology.json` を読みます。ファイルを別のホストに写しても、構成の変化は伝わりません。
- **フェイルオーバーとメンバーの変更はできません。** どちらもコントロールプレーン（`kotoy control` か `kotoy start`）が行います。手で起動したアカウントでは、書き込みリージョンが止まるとそのパーティションに書き込めなくなります。[動かしたまま構成を変える](operations.md)
- **パーティション数とリージョンは作成時に固定です。** 変えるには新しいディレクトリーで作り直します。
