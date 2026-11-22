# xdp-http

Linux 上の AF_XDP + smoltcp による HTTP/1.1 ロードジェネレータ。
カーネルの TCP ソケットを使わず、Ethernet / ARP / IPv4 / TCP を smoltcp で処理します。
AF_XDP の UMEM・リングと XDP プログラムのロードには xsk-rs / libxdp を使います。

## ビルド

Rust（edition 2024 と let chains 対応）、C コンパイラ、pkg-config、libclang、libelf、zlib が必要です。
Ubuntu / Debian の例:

```sh
sudo apt-get install build-essential pkg-config libclang-dev libelf-dev zlib1g-dev iproute2 ethtool python3
cargo build --release --locked
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

libxdp と libbpf は依存クレートからビルドします。libxdp は `use_cc_build` と
`use_precompiled_bpf` を指定し、Cargo レジストリへのビルド時書き込みと llc の要求を避けています。

## 実行

```sh
sudo target/release/xdp-http \
  --interface eth1 \
  --source 192.0.2.10/24 \
  --target 192.0.2.20 --port 8080 \
  --host example.test --path / \
  --connections 64 --duration 10 --timeout 5
```

- **専用 NIC / キューで実行してください。** libxdp の標準 XDP プログラムは登録した RX キューのトラフィックを AF_XDP に渡します。管理用 NIC の通常通信に影響します。
- `--source` は smoltcp 専用の未使用 IPv4 アドレスです。Linux 側に同じ IP を設定しないでください。
- NIC は事前に UP にし、MTU は 1500 以上にします。MAC は対象インターフェースから取得します。
- 既定は generic/SKB + copy モード。`--native` で driver モード、`--native --zero-copy` でゼロコピーを要求します。未対応時に暗黙のフォールバックはしません。
- 既定は RX queue 0。`--queue N` で変更します。応答の IPv4/TCP と ARP が同じキューに届くよう RSS / NIC フィルターを設定してください。最初は専用 NIC を単一キューにすると確認しやすくなります。
- 同一サブネット外の宛先には `--gateway 192.0.2.1` を指定します。
- BPF ロード・ネットワーク管理・UMEM のロックに必要な権限が必要です。初回確認は root で実行します。UMEM 初期化が失敗する場合は memlock 上限も確認してください。

全オプションは `target/release/xdp-http --help` で確認できます。

## 隔離環境での実通信テスト

ビルド後、次を実行します。各テストケースに新しいネットワーク名前空間・veth・サーバーを作成し、終了時に破棄します。
既存のホスト NIC や IP アドレスは変更しません。

```sh
sudo unshare --net bash scripts/smoke.sh
```

スクリプトは通常応答・chunked・接続終了区切りの成功と、途中切断・RST・タイムアウトのエラー集計を検査します。
veth の送信チェックサム/GSO オフロードを無効化し、AF_XDP にチェックサム未完成のパケットが渡らないようにしています。
ユーザー名前空間の root だけでは、ホスト設定によって BPF のロードが拒否されます。

## 対応範囲と計測

- IPv4 / HTTP/1.1 GET。DNS、TLS、HTTP/2、IPv6、VLAN、HTTP pipelining は未対応。
- 単一スレッド・単一 RX キュー。各接続は応答を読み終えてから次のリクエストを送る closed-loop 型です。CPU を busy-poll します。
- keep-alive は既定で有効。`--no-keepalive` でリクエストごとに再接続します。
- Content-Length、chunked（拡張・trailer）、FIN による応答終端を処理します。本文は保存せずストリーム処理します。HTTP/1.0 は再接続します。
- ヘッダーは最大 32 KiB / 128 個、trailer 合計は最大 32 KiB。曖昧な Content-Length / Transfer-Encoding はエラーにします。
- レイテンシはリクエストを TCP 送信バッファに入れ始めてから応答全体の受信まで。TCP 接続時間は含みません。成功した HTTP 応答の平均・p50・p95・p99・最大を µs で表示します。4xx/5xx も HTTP 応答として計測し、ステータス別集計で区別します。
- RPS は完了応答数 / 総経過秒。接続確立と最後の応答待ち時間も分母に含みます。`--duration` 後は新規送信を停止し、処理中の応答を `--timeout` まで待ちます。Ctrl-C も同じ動作です。
- `request_errors` は送信開始後の HTTP/TCP エラーとタイムアウト。`connect_errors` は接続確立失敗。`timeouts` は request_errors の内数。`response_bytes` は HTTP ヘッダーと本文を含む受信バイト数です。
- 接続終了は TCP abort による RST を使います。終了した送信元ポートは 60 秒間再利用しません。単一 source IP でポートが枯渇した場合は再利用可能になるまで新規接続を待ちます。接続ごとの負荷ではこの制約が先に現れる場合があります。
- 応答が一件も完了しなければ非ゼロ終了します。途中のエラーがあっても完了応答があれば集計を表示して正常終了します。

RX/TX のフレームプールは分離し、TX completion を回収するまでフレームを再利用しません。
smoltcp との境界にはコピーと RX パケットごとの割り当てがあります。`--zero-copy` は NIC/UMEM 間の設定であり、アプリ全体がコピーなしになるわけではありません。性能値は対象 NIC 上で測定してください。

## 検証状況

ビルド、ユニットテスト9件、Clippy、テスト集計の Python テスト3件が成功しています。ユーザーによる root 権限での実行で、generic/SKB + copy モードの veth 実通信テスト全6ケースも成功しました。native XDP・zero-copy・同一キューの連続再起動は未確認です。詳細は `VALIDATION.md` を参照してください。

参考: [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html)、
[xsk-rs](https://docs.rs/xsk-rs/0.8.0/xsk_rs/)、
[smoltcp Device](https://docs.rs/smoltcp/0.12.0/smoltcp/phy/trait.Device.html)。
