# 複数リージョンの測定結果

multi region の3リージョン構成で、整合性レベルごとの読み書きの遅延と、古い値を読む頻度を測った。仕組みは[リージョン間の複製と整合性](../architecture/multi-region.md)にある。

## 再現手順

JDK 25 と Python 3.9 以降を使い、リポジトリのルートで実行する。[測定スクリプト](../../benchmarks/multi_region.py)

```sh
./gradlew :server:installDist
PYTHONPATH=python python3 benchmarks/multi_region.py --operations 20
```

## 何を測ったか

- **構成:** tokyo（書き込みリージョン）・osaka・virginia の3リージョン、1パーティション。9プロセスを1台のホストで動かす。
- **擬似 RTT:** tokyo–osaka 10ms、tokyo–virginia 150ms、osaka–virginia 160ms。ゲートウェイとレプリケーターのリージョン間呼び出しの前後に、RTT の半分ずつ待ちを入れる。
- **書き込み・読み取り:** tokyo と virginia のクライアントが、それぞれ20件を upsert し、直後に同じアイテムを読む。値は20回の中央値。
- **古い読み取り:** tokyo が書き込みの完了を返した直後に、別セッションの virginia が同じアイテムを読み、古い値だった回数。

## 測定結果

2026-12-08、macOS arm64、Temurin 25.0.5、Ratis 3.3.1。2ランの範囲を示す。

| レベル | tokyo 書き込み | tokyo 読み取り | virginia 書き込み | virginia 読み取り | virginia の古い読み取り |
| --- | ---: | ---: | ---: | ---: | ---: |
| strong | 222 ms | 24 ms | 368 ms | 30〜32 ms | 0/20 |
| bounded | 39〜43 ms | 31〜36 ms | 175〜187 ms | 25〜30 ms | 20/20 |
| session | 31〜33 ms | 10〜12 ms | 184〜186 ms | 27 ms | 20/20 |
| prefix | 34〜41 ms | 11 ms | 174〜181 ms | 3 ms | 20/20 |
| eventual | 39〜45 ms | 11〜12 ms | 174〜175 ms | 3 ms | 20/20 |

- **Strong の書き込み（tokyo）:** 最遠リージョン（virginia）との往復1回と、Raft の確定3回（書き込み、virginia での取り込み、ack）がかかる。取り込みの要求は書き込みリージョンで先に待っているので、取り込みの片道と ack の片道で往復1回になる。
- **Strong の書き込み（virginia）:** さらに、書き込みリージョンへの往復と、global LSN の到達を知らせる片道が加わる。
- **Strong の読み取り（virginia）:** global LSN も書き込みの直後に届くので、たいていは tokyo に問い合わせずに返せる。
- **Session の読み取り（virginia）:** 自分の書き込みが virginia に届くのを、リージョン内で待つ。
- **virginia の書き込み（Strong 以外）:** 書き込みリージョンとの往復（150ms）と、tokyo での Raft の確定がかかる。Bounded も、遅れの判定は書き込みリージョンの中で済むので同じになる。
- **古い読み取り:** Strong 以外では、tokyo の完了直後に virginia が読むと毎回古い値だった。virginia に届くまで、少なくとも片道の75ms かかるため。

## 未解明の点

- **弱いレベルの tokyo の書き込み:** 31〜45 ms で、1リージョンの3メンバー（約 20 ms）より遅い。他リージョンの ack の分だけ書き込みリージョンの Raft ログが増え、1台のホストで9プロセスがディスクと CPU を分け合っているためと推定しているが、検証していない。
- **ばらつき:** 各条件1〜3ランで、ランごとに数 ms〜10 ms 程度ずれる。複数ホストでの測定はしていない。
