# 検証記録

2026-11-22、この作業環境で実行。

- `cargo test --locked`: 9 件成功。分割 HTTP 応答、全分割境界、Content-Length、chunked/trailer、FIN 区切り、途中切断、曖昧な framing、ヘッダー上限、大きな本文、ポートの一意性と再利用待ちを検査。
- `cargo clippy --all-targets --locked -- -D warnings`: 成功。
- `cargo build --release --locked`: 成功。
- `target/release/xdp-http --help`: 成功。
- `bash -n scripts/smoke.sh`: 成功。

実通信テストとして `unshare --user --map-root-user --net bash scripts/smoke.sh` を実行。
veth 作成、オフロード設定、HTTP fixture 起動、インターフェース情報取得と UMEM 初期化まで進んだが、
libbpf の BPF ロードが `Operation not permitted` となり AF_XDP ソケット作成が失敗した。
ホストの `kernel.unprivileged_bpf_disabled` は 2。通常の `sudo -n true` はパスワードが必要で失敗。

## ユーザーによる root 権限での実通信確認

`sudo unshare --net bash scripts/smoke.sh` の共有ログで、generic/SKB + copy モードの以下を確認。

| 応答 | 完了数 | リクエストエラー | 接続エラー |
| --- | ---: | ---: | ---: |
| Content-Length | 6419 | 0 | 0 |
| chunked / trailer | 6281 | 0 | 0 |
| 接続終了区切り | 2074 | 0 | 0 |

bpffs 不在のため libxdp は dispatcher なしの単一プログラムにフォールバックしたが、上記3ケースは成功。
4ケース目の起動は `Device or resource busy (os error 16)` で失敗し、旧スクリプトの集計読み取りも `KeyError` で失敗した。
正確な EBUSY の発生箇所はログだけでは未特定。依存ライブラリのコードには socket drop 時の削除・detach 処理がある。

再利用による干渉を避けるため、スクリプトをケースごとに新しいネットワーク名前空間・veth・サーバーを作成する構成に変更。
起動失敗と期待するリクエストエラーを明示的に区別し、エラー種別・集計の整合性も検査する。
検査ロジックの Python テスト3件と bash 構文検査は成功。

### 修正版の全ケース成功

ユーザーが修正版を root 権限で実行し、共有ログの末尾で `AF_XDP smoke tests passed` を確認。

| ケース | 送信開始 | 完了 | リクエストエラー | タイムアウト |
| --- | ---: | ---: | ---: | ---: |
| `/` | 6330 | 6330 | 0 | 0 |
| `/chunked` | 6125 | 6125 | 0 | 0 |
| `/close` | 1808 | 1808 | 0 | 0 |
| `/truncated` | 2165 | 0 | 2165 | 0 |
| `/reset` | 2449 | 0 | 2449 | 0 |
| `/stall` | 2 | 0 | 2 | 2 |

全ケースで接続エラーは0。後半3ケースの非ゼロ終了と `no HTTP responses completed` は期待どおり。
正常応答の完了、途中切断・RSTの失敗判定、タイムアウト、集計整合性を実通信で確認できた。
bpffs 不在の警告は残るが、単一プログラムへのフォールバックで全ケースが成功した。

**generic/SKB + copy モードの veth 実通信テストは成功。同一キューの連続再起動、native XDP、zero-copy は未確認。上記は Python fixture に対する機能確認であり、性能ベンチマークではない。**
以下をホスト root 権限で実行すると、成功応答とエラーケースを自動検査できる。

```sh
cd /home/hatoo/workspace/xdp-http
sudo unshare --net bash scripts/smoke.sh
```

この検証は専用ネットワーク名前空間で行い、既存のホスト NIC は変更しない。
