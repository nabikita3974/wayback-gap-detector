# Wayback Gap Detector（日本語版 README）

> This is the Japanese translation of [README.md](README.md).

特定のドメインの大量のURLから、[Wayback Machine](https://web.archive.org/) にアーカイブされて**いない**URLをまとめて検出するコマンドラインツールです。

---

## 特徴

- **大量のURLをまとめて調べられる**：指定したドメインのアーカイブ済みURLを Wayback Machine の CDX API でまとめて取得し、手元のリストと突き合わせます。URLを1件ずつ問い合わせずに済み、照合のときもリストをメモリにため込まないので、数百万、数千万件のリストにも向いています。
- **表記が違っても照合できる**：スキーム、`www.` の有無、末尾のスラッシュ、クエリの順番、パーセントエンコードなどが違っても、同じURLとして扱います（スキーム、`www.`、パス・クエリの大文字小文字は区別することもできます）。
- **取得結果を使い回せる**：取得した一覧はキャッシュに保存されるので、`TARGET_URL` と設定が同じなら、リストを替えても次回からは問い合わせずに照合できます。取得が途中で止まっても、続きから再開できます。
- **結果はテキストファイルで受け取れる**：アーカイブされていないURLを、リストに書いたとおりの表記と順番で1行ずつ書き出します。アーカイブ済みのURLも別ファイルに書き出せます。

---

## 要件

- Python 3.11+（3.11と3.15でテスト済み）

---

## インストール

[uv](https://docs.astral.sh/uv/) か [pipx](https://pipx.pypa.io/) で PyPI からインストールします:

```bash
uv tool install wayback-gap-detector
# または
pipx install wayback-gap-detector
```

更新するときは `uv tool upgrade wayback-gap-detector` か `pipx upgrade wayback-gap-detector` を実行してください。

仮想環境の中で `python -m pip install wayback-gap-detector` を実行してもインストールできます（更新するときは `--upgrade` を付けます）。

---

## 使い方

```
waygap TARGET_URL [OPTIONS]
```

`TARGET_URL` はCDX APIに渡すワイルドカードURLです（例: `https://example.com/blog/*`）。

1回の実行で調べるのは `TARGET_URL` の範囲だけです。範囲外のURL（別ドメインのURLなど）が入力リストにあると、アーカイブ済みでも未アーカイブとして出力されます。

複数のドメインにまたがるリストは、ドメインごとに入力ファイルを分け、`TARGET_URL` と `--output`（`--output-archived` を使う場合はそれも）を変えて実行してください（`--cache` も分けると、次回もキャッシュを使い回せます）。ドメインごとのURLが少ない場合は、ドメインが混ざったリストをそのまま調べられる他のツール（Save Page Now for Google Sheets など）のほうが向いています。

### オプション

| オプション | 既定値 | 説明 |
|--------|---------|-------------|
| `--ignore-protocol` | 有効 | `http` と `https` を同一視（既定ではスキームを含まないキーになる） |
| `--no-ignore-protocol` | — | `http` と `https` を区別（全バリエーションを取得するため遅くなることがある） |
| `--ignore-www` | 有効 | `www.example.com` / `www2.example.com` 等を同一視（先頭の `www`/`wwwN.` を除去） |
| `--no-ignore-www` | — | `www.example.com` と `example.com` を区別（全バリエーションを取得するため遅くなることがある） |
| `--ignore-case` | 有効 | パスとクエリ名・値の大文字小文字を区別しない（ホスト名は常に区別しない） |
| `--no-ignore-case` | — | パスとクエリの大文字小文字を保持（全バリエーションを取得するため遅くなることがある） |
| `--input FILE` | `urls.txt` | ローカルURLリストファイルのパス |
| `--output FILE` | `not_archived.txt` | 未アーカイブURLの出力ファイル |
| `--cache FILE` | `archived_cdx.db` | CDX取得結果のキャッシュファイル（SQLite） |
| `--refresh` | — | 既存キャッシュを無視して再構築 |
| `--no-cache` | — | 一時DBを使用（キャッシュを再利用も保持もしない） |
| `--fetch-mode MODE` | `auto` | pagination とフォールバック（`auto`）、または逐次取得（`resume-key`）を選択 |
| `--page-size N` | *(サーバ既定値)* | CDX paginationのページサイズ（web.archive.org の既定は1ブロック/ページ） |
| `--workers N` | `2` | 並列ページ取得のワーカー数（リクエストは全ワーカー合計で2.5秒に1回までに制限） |
| `--batch-size N` | `500` | DB照合時のURL照会バッチサイズ |
| `--output-archived [FILE]` | `archived.txt` | アーカイブ済みURL（照合された手元入力行）もファイルに書き出す |
| `--resume-key KEY` | *(なし)* | 中断した `resumeKey` 取得を再開（paginationモードは自動再開） |
| `--limit N` | *(サーバ 既定値)* | `resumeKey` 逐次取得専用の1リクエストあたりチャンク量（paginationモードでは無視される） |
| `--version` | — | プログラムのバージョンを表示して終了 |
| `-v`, `--verbose` | — | DEBUGレベルのログを有効化 |

---

## 使用例

### 基本的な使い方

`https://example.com/blog/*` のCDXレコードをすべて取得し、アーカイブに存在しないURLを `not_archived.txt` に書き出します:

```bash
waygap "https://example.com/blog/*" --input urls.txt
```

### キャッシュと出力ファイルの指定

```bash
waygap "https://example.com/blog/*" \
  --input urls.txt \
  --cache my_cache.db \
  --output missing.txt
```

完了済みのキャッシュは `--refresh` を指定するまで再利用されます。キャッシュ作成後にアーカイブされたURLを含めるには `--refresh` を使ってください。

予期しないエラーの調査には `-v` を追加するとトレースバックも表示されます。

### 取得方式を選ぶ

既定の `--fetch-mode auto` は pagination を使い、利用できない場合は
resumeKey による逐次取得に切り替わります。pagination を確認せずに逐次取得を選ぶには:

```bash
waygap "https://example.com/blog/*" --fetch-mode resume-key
```

設定が一致する完了済みキャッシュは、どちらの方式でも再利用します。
再取得するには `--refresh` を使ってください。未完了の pagination キャッシュを
`resume-key` に切り替えると、保存済み URL を保持し、先頭から逐次取得します。
`--workers` と `--page-size` は pagination のリクエストにだけ適用されます。
`--limit` は逐次取得のチャンクサイズを指定します。

### 中断した取得の再開

paginationモード（既定）は自動で再開します: 完了済みページはキャッシュDBに記録されるため、同じコマンドを再実行すれば続きから取得します。手動での削除は不要です。キャッシュを意図的に一から作り直したい場合のみ `--refresh` を使います。

`--resume-key` が必要になるのは `resumeKey` 経路（`--fetch-mode resume-key` を指定した場合、またはサーバがpagination非対応の場合）のみです。逐次取得が途中で停止したら、ツールがログに出力する `--resume-key` オプションを同じコマンドで指定してください。

---

## 入力ファイル形式

`urls.txt`（または `--input` で指定したファイル）はUTF-8で保存し、1行に1URLを記述します:

```
https://example.com/blog/post-1
https://example.com/blog/post-2
https://example.com/blog/post-3
```

空行は無視されます。

surtキーに変換できないURL（例: ポート番号が65535を超えるもの）の入力行は、未アーカイブとして出力されます。

---

## URL突合の仕組み（surtキー）

CDX応答と手元URLリストの**両辺**を、同一のフラグ設定で [surt](https://github.com/internetarchive/surt) のキーに変換して突き合わせます。
例: `https://www.example.com/blog/post-1/` → `com,example)/blog/post-1`。既定ではホスト先頭の `www.`（`www2.` 等）が除去され、パス末尾のスラッシュも落ちるため、これらの表記差は同じキーになります。

**寛容モード（既定）** は surt の既定値＝CDXが `urlkey` で使う正規化系譜そのもの:

- `http`/`https` を同一視（キーにスキームを含まない）
- `www.example.com`・`www2.example.com` 等は先頭の `www`/`wwwN.` が除かれ `example.com` と同じキーになる
- パスを小文字化、クエリ引数を辞書順ソート＋小文字化
- パーセントエンコードの展開（`%7E`→`~`）、IDNホストのpunycode化（`xn--…`）、fragment/userinfo除去、既定ポート除去

**厳格モード**（`--no-ignore-www`、`--no-ignore-protocol`、`--no-ignore-case` のいずれか）は選択した区別を保持します。取得する行が増えるため、寛容モードより遅くなることがあります。
例: `--no-ignore-www` では `http://www.a.com/p` は `com,a,www)/p` になります（既定では `com,a)/p`）。
`--no-ignore-case` では `/Page?Q=Value` と `/page?q=value` を区別します。ホスト名の大文字小文字は区別しません。

---

## 開発

開発には [uv](https://docs.astral.sh/uv/) を使用します。`uv sync` で仮想環境（`.venv`）の作成とツールおよび依存関係のインストールが完了します（必要なPythonも自動で用意されます）。チェックアウトしたディレクトリからは `uv run waygap ...` でツールを実行できます。

```bash
uv sync
uv run pytest                           # テスト（外部ネットワーク呼び出しなし。API呼び出しはモック化）
uv run ruff check .                     # Lint
uv run ruff format --check .            # フォーマットチェック
uv run basedpyright                     # 型チェック
```

CIでも同じチェックを実行します。
バージョンは `waygap.py` の `__version__` のみで定義します。`uv build` でwheelとソースアーカイブを作成できます。
内部設計は [ARCHITECTURE.md](ARCHITECTURE.md) を参照してください。`git blame` からフォーマットコミットを除外するには
`git config blame.ignoreRevsFile .git-blame-ignore-revs` を実行します。

Issueやプルリクエストは歓迎します。プルリクエストは1つの論理的変更に絞ってください。

---

## 貢献者

- [nabikita3974](https://github.com/nabikita3974)
- [abhinavrastogi2627](https://github.com/abhinavrastogi2627)
- [imshah-id](https://github.com/imshah-id)

---

## 謝辞

- Wayback Machine と CDX API を提供する [Internet Archive](https://archive.org/)
- URL正規化に使用している [surt](https://github.com/internetarchive/surt)
- CDX API のリクエスト上限の参考にした、EDGI の [wayback](https://github.com/edgi-govdata-archiving/wayback)

---

## ライセンス

このプロジェクトは **AGPL-3.0-or-later**（[GNU Affero General Public License v3以降](https://www.gnu.org/licenses/agpl-3.0.html)）の下で公開されています。

依存ライブラリ [surt](https://github.com/internetarchive/surt) がAGPL-3.0-or-laterであるため、この依存とともに本ツールを配布する場合、結合著作物は同一ライセンスになります。
