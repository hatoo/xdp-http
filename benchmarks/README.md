# shb と xdp-http の比較

```sh
cd /home/hatoo/workspace/xdp-http
sudo python3 benchmarks/compare.py
```

約3分で完了。`benchmark-results/<日時>/SUMMARY.md` に中央値の比較表、
`results.json` に各測定値、各試行ディレクトリに生ログ・実行コマンド・nginx 設定を保存する。
いずれかの測定で接続・リクエストエラーが出た場合は中断し、その測定を採用しない。

条件:

- HTTP/1.1 GET、keep-alive、5-byte の固定応答、nginx 2 workers。
- 接続数 1 / 16 / 64 / 256。各ツール5秒×3回、実行順を交互に変更し中央値を集計。
- 接続数ごとに各ツール1秒の試行を先に実行して除外する。これは別プロセス・別名前空間であり、測定接続そのもののウォームアップではない。
- クライアントは CPU 2 に固定、shb は `-t 1`。nginx は CPU 4,6 に固定。この環境では別物理コア。
- 両者ともクライアント・サーバーを別ネットワーク名前空間に置き、veth を通る。shb だけ loopback を使う比較にはしない。
- AF_XDP は generic/SKB + copy。両者とも veth の checksum / segmentation / GRO オフロードを無効化。
- 毎試行、新しい名前空間と veth を作り、終了時に破棄。ホストの既存 NIC 設定は変更しない。
- shb は現在の作業ツリーの release ビルド。未コミット変更を含む。バイナリ SHA256・git HEAD・変更概要を記録。
- xdp-http は `/usr/local/bin/xdp-http` を使用。ビルドし直したら先にインストールを更新する。

環境・バイナリは `--client-cpu`、`--server-cpus`、`--shb`、`--xdp`、`--nginx` で変更可能。
本番計測の長さは `--duration 10 --repeats 5` などで変更できる。

これは WSL / veth 上の比較であり、実 NIC の native XDP / zero-copy 性能には一般化できない。
サーバー側の上限にも影響される。CPU 秒はクライアントプロセスとそのスレッドのみで、
全 softirq やサーバーの負荷は含まない。レイテンシは各ツールの報告値で、定義差がありうる。

本体への file capabilities だけでは、名前空間と veth を作るこのスクリプト全体には権限が足りない。
そのため環境作成を含む測定には sudo が必要。
