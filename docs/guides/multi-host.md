# 複数のホストで動かす

`kotoy start` は、全メンバーを1台のマシンで動かします。メンバーを別々のホストに置くときは、コントロールプレーンを `kotoy control` で起動し、各ホストで `kotoy node` を起動します。メンバーとドライバーは、コントロールプレーンの HTTP API からアカウントの構成（topology）を受け取ります。コントロールプレーンは1台でも動きます。止まってもフェイルオーバーを続けたいときは、3つのサイトに1つずつ置きます（[コントロールプレーンを3つのサイトに置く](#コントロールプレーンを3つのサイトに置く)）。

```mermaid
flowchart LR
    subgraph ctl["制御用ホスト"]
        CP["kotoy control ./account<br/>コントロールプレーン・コンソール・HTTP API"]
        F[("topology.json<br/>token")]
        CP --- F
    end
    subgraph members["メンバーのホスト（10.0.0.1〜3）"]
        N1["kotoy node URL … tokyo 1"]
        N2["kotoy node URL … tokyo 2"]
        N3["kotoy node URL … tokyo 3"]
    end
    subgraph app["アプリのホスト"]
        A["Client(URL, 'tokyo')<br/>kotoy driver"]
    end
    N1 & N2 & N3 -. "GET /api/topology" .-> CP
    A -. "GET /api/topology" .-> CP
    A -- "読み書き（gRPC）" --> members
    CP -- "フェイルオーバー・メンバーの変更（gRPC）" --> members
```

- **構成の配布:** メンバーとドライバーは、起動時に `GET /api/topology` で構成を読みます。その後も要求をコントロールプレーンに待たせておき（long poll）、フェイルオーバーやメンバーの変更があると、すぐに新しい構成を受け取ります。
- **読み書きの経路:** ドライバーはメンバーへ直接つなぎます。コントロールプレーンは読み書きの経路に入りません。

## 1. コントロールプレーンを起動する

制御用のホストで、メンバーを置くホストを `--hosts` に並べて起動します。

```console
$ kotoy control ./account --hosts tokyo=10.0.0.1,tokyo=10.0.0.2,tokyo=10.0.0.3 --partitions 2 --listen 0.0.0.0:8080
starting tokyo x3 with 2 partition(s) in /srv/kotoy/account
start each member on its host, with KOTOY_TOKEN set to the token:
  10.0.0.1: kotoy node http://ctl:8080/ DIRECTORY tokyo 1
  10.0.0.2: kotoy node http://ctl:8080/ DIRECTORY tokyo 2
  10.0.0.3: kotoy node http://ctl:8080/ DIRECTORY tokyo 3
{"ready":true,"console":"http://ctl:8080/","directory":"/srv/kotoy/account","token":"/srv/kotoy/account/token","replica":1,"site":"control"}
```

- **`--hosts`:** 1メンバーにつき1項目を、メンバー番号の順に並べます。リージョンは最初に現れた順です。複数のリージョンなら `tokyo=10.0.0.1,tokyo=10.0.0.2,tokyo=10.0.0.3,osaka=10.0.1.1,osaka=10.0.1.2,osaka=10.0.1.3` のように続けます。リージョンごとの台数は違ってかまいません。
- **ポート:** 1つのメンバーは、物理パーティションごとに1つのポートで待ち受けます。既定では 7100 から連番です（2パーティションなら 7100 と 7101）。`10.0.0.1:9000` のように書くと 9000 から使います。同じホストに2つのメンバーを置くと、2つ目は前のメンバーの続きの番号を使います。
- **トークン:** `--listen` がループバック以外なら、HTTP API はトークンを求めます。最初の起動で `DIRECTORY/token`（所有者だけが読める）を作ります。環境変数 `KOTOY_TOKEN` があれば、そちらを使います。
- **ほかのオプション:** `--partitions`、`--write-regions`、`--consistency`、`--auto-failover`、`--indexes` は `kotoy start` と同じです。`--rtt` は擬似的な遅延を足すだけなので、実際に離れたホストでは付けません。[kotoy control](../reference/cli.md#kotoy-control)
- **開き直し:** 同じディレクトリーを渡すと、`DIRECTORY/control` にある Raft のログから構成を戻して開き直します。このとき渡せるのは `--listen` だけです。
- **ディレクトリーの中身:** `control.json`（コントロールプレーンのレプリカの設定）、`control/`（Raft のログ）、`topology.json`（適用した最新の構成。[設定の項目](../reference/topology.md#作成後に変えられるもの)は、書き換えて開き直すと反映される）、`token` です。

## 2. 各ホストでメンバーを起動する

`DIRECTORY/token` の中身を各ホストに渡し、`KOTOY_TOKEN` に入れて `kotoy node` を起動します。URL には、コントロールプレーンに届く名前かアドレスを使います。

```sh
export KOTOY_TOKEN='（制御用ホストの ./account/token の中身）'
kotoy node http://ctl:8080/ /var/lib/kotoy/tokyo-n1 tokyo 1
```

- **待ち受け:** 構成に書かれた自分のアドレス（`10.0.0.1:7100` など）で待ち受けます。NAT の内側などで、そのアドレスがホストのネットワークインターフェースにないときは、`--bind 0.0.0.0` を付けます。
- **起動の完了:** 全パーティションのグループに参加すると、`{"ready":true,"region":"tokyo","member":1,"host":"10.0.0.1"}` を1行出します。
- **構成の保存:** 最後に受け取った構成を `DIRECTORY/topology.json` に書きます。コントロールプレーンが止まっていても、これを使って起動し直せます。
- **再起動:** 同じディレクトリーを渡すと、続きのログから再開します。ディレクトリーには、グループ ID・メンバー番号・アドレスが記録されていて、構成と違えば起動しません。
- **常駐:** プロセスの監視と再起動は、systemd などに任せます。

## 3. アプリから接続する

アプリのホストでも、コントロールプレーンの URL とトークンを渡します。

```python
from kotoydb import Account

account = Account("http://ctl:8080/", token="...")     # token を省くと KOTOY_TOKEN を使う
with account.client("tokyo") as client:                 # Client("http://ctl:8080/", "tokyo", token="...") と同じ
    client.wait_ready()
    client.container("orders").upsert_item({"id": "o1", "customerId": "c1", "total": 30})
```

- **ドライバー:** `Client` は、アプリのホストで `kotoy driver` を子プロセスとして起動します。ドライバーは構成を URL から読み、メンバーへ直接つなぎます。
- **複数のレプリカ:** コントロールプレーンが3レプリカなら、`Account(["http://ctl-tokyo:8080/", "http://ctl-osaka:8080/"])` のように URL を並べます。答えないレプリカは飛ばします。1つ渡せば、ほかのレプリカの URL は構成から分かります。
- **Web コンソール:** ブラウザーで `http://ctl:8080/` を開くと、トークンを聞かれます。入力したトークンは、そのタブを閉じるまで残ります。[Web コンソール](console.md)

## 4. 構成を変える

フェイルオーバーとスナップショットは、[動かしたまま構成を変える](operations.md)と同じ手順です。`Account` は `LocalAccount` と同じ名前のメソッド（`failover`、`add_member`、`remove_member`、`snapshot`、`events` など）を持ちます。

メンバーの追加と削除は、プロセスをコントロールプレーンが起動・停止しないので、手順が変わります。

```python
import time

new = account.add_member("tokyo", host="10.0.0.4")   # 4。topology.json に記録だけして、すぐ返る
# 10.0.0.4 で: kotoy node http://ctl:8080/ /var/lib/kotoy/tokyo-n4 tokyo 4
while not account.joined("tokyo", new):
    time.sleep(1)
account.remove_member("tokyo", 1)                     # 10.0.0.1 の kotoy node は自分で終わる
```

| 操作 | `kotoy control` での動き |
| --- | --- |
| 追加 | 新しい番号とアドレスを `topology.json` に記録して、すぐ返る（出来事 `member_pending`）。そのホストで `kotoy node` が起動して応答すると、コントロールプレーンが全グループの構成に加える。全グループに加わると、出来事 `member_added` を記録する |
| 削除 | 全グループの構成から外し、`topology.json` から消す。外されたメンバーは、構成に自分がいないことを知って終わる。データディレクトリーは残るので、不要なら手で消す |
| 交換 | 1回の操作ではできない。追加して、新しいメンバーが加わったことを確かめてから、古いメンバーを外す |

- **コンソールから:** 「＋ メンバーを追加」でホストを入力すると、起動するコマンドが表示されます。加わるまでは、そのメンバーが「参加待ち」と表示されます。
- **ホストの移動:** メンバーのアドレスは変えられません。別のホストへ移すときは、新しいホストにメンバーを追加してから、古いメンバーを外します。

## コントロールプレーンを3つのサイトに置く

コントロールプレーンは、自分の Raft グループで構成を複製します。3つのレプリカを別々のサイトに置くと、1つが止まっても、残りの2つがリーダーを選び直してフェイルオーバーとメンバーの変更を続けます。2リージョンなら、3つ目のレプリカは witness として第3のサイトに置きます。

```mermaid
flowchart LR
    subgraph tokyo["tokyo"]
        C1["kotoy control<br/>--id 1 --site tokyo"]
        T["kotoy node … tokyo 1〜3"]
    end
    subgraph osaka["osaka"]
        C2["kotoy control<br/>--id 2 --site osaka"]
        O["kotoy node … osaka 1〜3"]
    end
    subgraph witness["witness（第3のサイト）"]
        C3["kotoy control<br/>--id 3 --site witness"]
    end
    C1 <-- "Raft（gRPC）" --> C2
    C2 <-- "Raft（gRPC）" --> C3
    C1 <-- "Raft（gRPC）" --> C3
    T -. "構成・リース（HTTP）" .-> C1 & C2 & C3
    O -. "構成・リース（HTTP）" .-> C1 & C2 & C3
```

各サイトで、同じ `--peers` と自分の `--id`・`--site` を付けて `kotoy control` を起動します。アカウントを作るのは `--hosts` を渡した1つだけで、ほかのレプリカは構成を受け取るまで待ちます。どの順に起動してもかまいません。

```sh
export KOTOY_TOKEN='（全レプリカで同じ値）'
PEERS=1=10.0.0.9:7090,2=10.0.1.9:7090,3=10.0.2.9:7090

# tokyo の制御用ホスト（10.0.0.9）
kotoy control ./control --peers $PEERS --id 1 --site tokyo --listen 0.0.0.0:8080 \
  --hosts tokyo=10.0.0.1,tokyo=10.0.0.2,tokyo=10.0.0.3,osaka=10.0.1.1,osaka=10.0.1.2,osaka=10.0.1.3 \
  --partitions 2 --auto-failover 30
# osaka の制御用ホスト（10.0.1.9）
kotoy control ./control --peers $PEERS --id 2 --site osaka --listen 0.0.0.0:8080
# witness のホスト（10.0.2.9）
kotoy control ./control --peers $PEERS --id 3 --site witness --listen 0.0.0.0:8080
```

- **`--peers`:** 全レプリカの Raft のアドレスです。全レプリカに同じ値を渡します。レプリカ同士は、このポートの gRPC で合意します。
- **トークン:** レプリカが2つ以上で、`--listen` がループバック以外なら、`KOTOY_TOKEN` が必須です。全レプリカに同じ値を渡します。メンバーとドライバーは、どのレプリカにも同じトークンで話しかけるためです。
- **URL の登録:** 各レプリカは、自分のコンソールの URL を構成に登録します。`--listen` がすべてのインターフェース（`0.0.0.0`）なら、URL のホストはマシンのホスト名です。そのホスト名をほかのホストから引けるようにしておきます。
- **メンバーの起動:** `kotoy node http://ctl-tokyo:8080/,http://ctl-osaka:8080/ …` のように、URL をカンマで並べて渡します。1つでも、ほかのレプリカの URL は構成から分かります。
- **出力:** 準備ができると、各レプリカが `{"ready":true,…,"replica":2,"site":"osaka"}` を出します。`--hosts` を渡していないレプリカは、その前に `waiting for the topology from the other control plane replicas` を出します。
- **開き直し:** 同じディレクトリーで起動すると、`DIRECTORY/control.json`（グループ ID、自分の番号とサイト、全レプリカのアドレス）と Raft のログから戻ります。このとき渡せるのは `--listen` だけです。
- **リーダー:** 変更（フェイルオーバー、メンバーの変更、リースの付与）はリーダーだけが行います。ほかのレプリカに変更を送ると、503 とリーダーの URL が返ります。`Account` は、そのリーダーへ送り直します。コンソールの概要には、レプリカごとのサイトとリーダーが出ます。

### リース

自動フェイルオーバー（`--auto-failover`）を有効にした multi region のアカウントでは、書き込みリージョンはコントロールプレーンから借りたリースの間だけ書き込みます。リースの長さは `--auto-failover` の半分です（30 秒なら 15 秒）。

- **切り離された書き込みリージョン:** コントロールプレーンの過半数に届かないと、リースが切れた時点で書き込みを `no_lease` で拒否します。ほかのリージョンがフェイルオーバーで書き込みを始めるのは、その後です。2つのリージョンが同時に書き込みを受け付けることはありません。
- **置き場所の条件:** 書き込みリージョンからコントロールプレーンの過半数に届かないと、書き込みリージョン自体が無事でも書き込みが止まります。レプリカは、どのリージョンが切り離されても残りの側に過半数が残るように置きます。
- **リースを使わない構成:** 自動フェイルオーバーなしのアカウントは、リースを使いません。コントロールプレーンが止まっても書き込みは続きますが、切り離された書き込みリージョンは、強制フェイルオーバーの後も書き込みを受け付け続けます。強制フェイルオーバーは、旧書き込みリージョンが止まっていると確かめてから行います。[強制フェイルオーバーと取り消し](../architecture/multi-region.md#強制フェイルオーバーと取り消し)

## 通信と開けるポート

| 通信 | プロトコル | 宛先のポート |
| --- | --- | --- |
| メンバー・ドライバー・ブラウザー → コントロールプレーン（構成、リース、コンソール） | HTTP | `--listen` のポート |
| コントロールプレーンのレプリカ ↔ レプリカ（Raft） | gRPC | `--peers` に書いたポート |
| メンバー ↔ メンバー（同じリージョンの Raft、リージョン間の change feed と ack） | gRPC | 各メンバーの 7100 から、物理パーティションの数だけ |
| コントロールプレーン → メンバー（状態の確認、フェイルオーバー、構成の変更） | gRPC | 同上 |
| ドライバー → メンバー（自リージョンでの読み取り、書き込みリージョンへの書き込み） | gRPC | 同上 |

## コントロールプレーンが止まったとき

3レプリカのうち1つが止まっても、残りの2つで続けます。リーダーが止まると、1〜2秒で残りの2つがリーダーを選び直します。止まったレプリカを同じディレクトリーで起動し直すと、ログの続きを受け取って追いつきます。

過半数（1レプリカなら、その1つ）が止まると、次のようになります。

- **読み書き:** 続きます。メンバーとドライバーは、最後に受け取った構成を使い続けます。ただし、リースを使うアカウントでは、リースが切れると書き込みが止まります。
- **止まる操作:** フェイルオーバー（自動を含む）とメンバーの変更です。
- **メンバーの再起動:** `DIRECTORY/topology.json` に保存した構成で起動できます。
- **新しいクライアント:** 起動できません。ドライバーは起動時に構成を URL から読むためです。
- **起動し直したとき:** 同じディレクトリーで起動すると、Raft のログから構成を戻し、各グループの状態と突き合わせます。決めたまま始まっていないフェイルオーバーは続け、決める前に止まった計画フェイルオーバーは止めた書き込みを再開させ、途中のメンバーの変更を続けます。

## 制約

- **メンバー間とレプリカ間の通信は暗号化も認証もしません。** Raft の gRPC は平文です。メンバーとレプリカのポートに届く相手は、誰でも要求を送れます。信頼できるネットワークに置き、ファイアウォールで制限します。
- **HTTP API は平文の HTTP です。** トークンも平文で流れます。信頼できるネットワークの外から使うときは、TLS を終端するリバースプロキシを前に置きます。
- **レプリカの数とアドレスは作った後に変えられません。** `--peers` は作成時に `control.json` に記録されます。レプリカを別のホストへ移すには、アカウントを作り直します。
- **時計:** リースは、各ホストで経過時間を数えます。時計の進み方の違いは、待ち時間の 10% と 200 ms の余裕で吸収します。コンソールの「リクエストの流れ」は、各ホストの時刻をそのまま比べます。NTP などで時計をそろえておきます。
- **リージョン間の遅延:** 実際のネットワークの遅延がそのままかかります。`--rtt` は足しません。
