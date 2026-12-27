# LOLRanksSummary

**LOLRanksSummary** は、Discord 上で動作する League of Legends (LoL) のランク情報追跡・分析ボットです。
OP.GG からデータを取得し、ユーザーのランク推移を記録、定期的にグラフやレポート形式で Discord チャンネルに通知します。

## 主な機能

- **ランク自動追跡**: 登録済みユーザーのランク情報を毎日 23:55 に自動収集・保存します。
- **並行更新処理**: 全ユーザーの OP.GG 更新リクエストを同時に送信し、高速にデータを取得します。
- **マルチサーバー対応**: 複数の Discord サーバーで独立して動作し、サーバーごとにユーザーや通知設定を管理できます。
- **定期レポート**: 指定したタイミング・チャンネルに、日次/週次/月次のランク変動レポートを自動送信します（表形式・グラフ形式に対応）。
  - **日次 (Daily)**: 毎日指定時間に通知。
  - **週次 (Weekly)**: 毎週金曜日の指定時間に通知。
  - **月次 (Monthly)**: 毎月1日の指定時間に通知。
- **グラフ生成**: `/report` コマンドで、過去のランク推移を視覚的に確認できます。
- **手動更新**: `/fetch` コマンドで、リアルタイムのランク情報を即座に取得・反映できます。
- **自動エラー通知**: Riot IDの変更やアカウント削除によりデータが取得できなくなったユーザーを自動検知し、定期通知時等にチャンネルへ警告と削除手順を案内します。

## 必要条件

- Python 3.10+
- PostgreSQL Database
- Discord Bot Token

### 依存ライブラリ

| ライブラリ | 用途 |
| :--- | :--- |
| `discord.py >= 2.3.2` | Discord API ラッパー |
| `asyncpg >= 0.29.0` | 非同期 PostgreSQL クライアント |
| `apscheduler >= 3.10.4` | 定期実行スケジューラー |
| `matplotlib >= 3.8.0` | グラフ・画像生成（Agg バックエンド使用） |
| `pandas >= 2.2.0` | データ処理 |
| `tabulate >= 0.9.0` | テキスト表形式出力 |
| `opgg.py >= 3.1.0` | OP.GG データ取得用 |
| `python-dotenv >= 1.0.0` | 環境変数管理 |

## セットアップ

### 1. リポジトリのクローン
```bash
git clone https://github.com/371038-tooth/LOLRanksSummary.git
cd LOLRanksSummary
```

### 2. ライブラリのインストール
```bash
pip install -r requirements.txt
```
※ 日本語フォント（`assets/fonts/JapaneseFont.otf`）が `src/utils/graph_generator.py` で利用されます。環境に合わせて配置してください。

### 3. 環境変数の設定
以下の環境変数を設定してください（`.env` ファイル等）。

| 変数名 | 説明 | 例 |
| :--- | :--- | :--- |
| `DISCORD_BOT_TOKEN` | Discord Developer Portal で取得した Bot トークン | `MTE...` |
| `DATABASE_URL` | PostgreSQL 接続 URL | `postgresql://user:pass@localhost:5432/dbname` |
| `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` | （`DATABASE_URL` の代わりに個別の接続情報も使用可能） | |
| `DB_KEEPALIVE_INTERVAL_HOURS` | (任意) Bot 内 DB Keep-Alive の実行間隔（時間）。未指定時は `6`、`0` 以下で無効化。 | `6` |
| `DB_STATEMENT_CACHE_SIZE` | (任意) `asyncpg` の `statement_cache_size` を明示指定。未指定時はポート `6543` のみ `0`、それ以外は `asyncpg` デフォルト。 | `0` |
| `TZ` | (任意) タイムゾーン。Railway 等の Linux 環境では `Asia/Tokyo` を設定推奨。 | `Asia/Tokyo` |

※ 本ボットは内部で `Asia/Tokyo` タイムゾーンを強制する設定（`os.environ['TZ']`）を含んでおり、JST でのスケジュール実行およびレポート生成に最適化されています。

### 4. 起動
```bash
python src/main.py
```
初回起動時に `schema.sql` が読み込まれ、必要なテーブルが自動的に作成されます。

## Supabase 運用時の設定・自動停止対策

Supabase Free プランでは、一定期間（7 日間）アクティブなデータベースアクセスがないとプロジェクトが自動的に一時停止（pause）されます。本リポジトリでは、**Bot 内の定期 DB Keep-Alive** と **GitHub Actions による外部 Keep-Alive** の二重対策および接続安定化設定を導入しています。

### 1. 接続設定・新規環境変数
- **`DB_KEEPALIVE_INTERVAL_HOURS`**（デフォルト: `6`）
  - Bot 起動中、指定した時間間隔で軽量クエリ `SELECT EXISTS (SELECT 1 FROM users)` を実行します。
  - `0` 以下の整数を指定すると Bot 内の Keep-Alive を無効化できます（`daily_rank_fetch` など他ジョブは維持されます）。
  - 数値以外など不正値が設定された場合は警告ログを出力し、デフォルトの `6` 時間へフォールバックします。
  - 接続プール未初期化や一時的なネットワーク障害時は 1 回だけリトライ（1 秒待機）し、失敗しても Bot 本体の処理は停止しません。
- **`DB_STATEMENT_CACHE_SIZE`**（デフォルト: ポート `6543` は `0`、それ以外は `asyncpg` デフォルト）
  - `asyncpg` のプリペアドステートメントキャッシュサイズを上書きします。不正値（非整数・負数）は警告ログのうえポート由来のデフォルトへフォールバックします。
- **`max_inactive_connection_lifetime=300`**
  - DSN 経路・個別環境変数経路の双方で常に適用し、アイドル接続が Pooler やネットワーク機器側から切断されたまま再利用されるのを防ぎます。

### 2. Supabase 接続方式の選び方（Pooler `6543` vs `5432` vs Direct IPv6）
| 接続方式 | ポート | 特徴・推奨用途 | `statement_cache_size` の扱い |
| :--- | :--- | :--- | :--- |
| **Transaction Pooler** | `6543` | IPv4 対応・多数の短命接続向け（Railway / サーバーレス環境など）。 | ポート `6543` 検出時に自動で `0` を設定（Prepared Statement 不整合を回避）。 |
| **Session Pooler** | `5432` | IPv4 対応・通常の PostgreSQL 互換セッション（常駐 Bot 向け）。 | 未指定時は `asyncpg` デフォルトを使用。必要に応じて `DB_STATEMENT_CACHE_SIZE=0` を指定可能。 |
| **Direct Connection** | `5432` | IPv6 専用（IPv6 対応環境のみ接続可能）。 | 未指定時は `asyncpg` デフォルトを使用。 |

※ 接続 URL のスキームが `postgres://` の場合は自動的に `postgresql://` へ正規化されます。`DATABASE_PUBLIC_URL` と `DATABASE_URL` の両方が設定されている場合は `DATABASE_PUBLIC_URL` を優先します。

### 3. GitHub Actions による外部 Keep-Alive 設定
Bot が停止している間でも Supabase への定期アクセスを継続するため、`.github/workflows/supabase-keepalive.yml` で 6 時間ごと（`cron: '0 */6 * * *'`）に Supabase REST API（`/rest/v1/users?select=local_id&limit=1`）へ GET リクエストを送信します。

#### 必要な GitHub Secrets
リポジトリの **Settings → Secrets and variables → Actions** に以下を登録してください。

| Secret 名 | 値 | 備考 |
| :--- | :--- | :--- |
| `SUPABASE_URL` | `https://<project-ref>.supabase.co` | 末尾スラッシュは自動正規化されます。`https://` 必須。 |
| `SUPABASE_KEY` | `service_role` キー または `sb_secret_...` キー | RLS 有効環境でも確実に読み取れるようサーバーサイド用キーを推奨。`anon` / `sb_publishable_` キーを使う場合は `users` テーブルへの適切な RLS ポリシー設定が必要です。 |

※ `sb_secret_` / `sb_publishable_` 形式のキーは `apikey` ヘッダーのみを付与し、従来の JWT 形式キー（`service_role` / `anon`）は `apikey` と `Authorization: Bearer` の両方を付与します。

#### 動作確認手順
1. GitHub リポジトリの **Actions** タブを開く。
2. **Supabase Keep-Alive** ワークフローを選択し、**Run workflow** から手動実行する。
3. 成功ログ `Supabase Keep-Alive 成功 (HTTP 200)。` が表示されることを確認する。

#### 60 日非アクティブによる自動停止仕様と併用・再有効化
GitHub Actions では、パブリックリポジトリで **60 日間コミット等のアクティビティがない場合**、スケジュール実行（`schedule`）が自動的に無効化されます。
- Bot が常駐している場合は Bot 内 Keep-Alive（`DB_KEEPALIVE_INTERVAL_HOURS`）と併用することで停止リスクをさらに低減できます。
- ワークフローが無効化された場合は、Actions タブの **Supabase Keep-Alive** 画面に表示される **Enable workflow** ボタンから再有効化してください。

### 4. 万一プロジェクトが一時停止した場合の復旧手順と有料プラン
- Keep-Alive ワークフローで **HTTP 540** や接続失敗が発生した場合、Supabase プロジェクトが一時停止（paused）している可能性があります。
- **復旧手順**: Supabase Dashboard にログインし、対象プロジェクトを開いて **Resume project** をクリックして復帰させてください。復帰後、Actions タブからワークフローを手動実行し、Bot の動作も確認してください。
- **恒久対策**: 自動停止の運用自体をなくしたい場合は、Supabase の **Pro プラン** へのアップグレードをご検討ください（Pro プランでは非アクティブによる自動停止は発生しません）。

## テスト

実行・開発用依存ライブラリをインストールし、構文・重大エラーチェック（`flake8`）、テストコードスタイルチェック（`flake8`）、および `pytest` を実行します。

```bash
pip install -r requirements.txt -r requirements-dev.txt
flake8 src tests --select=E9,F63,F7,F82 --show-source --statistics
flake8 tests --max-line-length=120
python -m pytest -v
```

※ `src/` 配下の既存コードにおけるスタイル警告（PEP 8 細則等）は段階的に対応する方針とし、CI では重大エラー（構文エラー・未定義名など `E9,F63,F7,F82`）を必須 fail 対象、`tests/` 配下は `--max-line-length=120` のスタイル準拠を必須対象としています。

## GitHub Actions 運用

本リポジトリでは以下の GitHub Actions ワークフローを使用しています。

| ワークフロー | ファイル | 用途 |
| :--- | :--- | :--- |
| **CI** | `.github/workflows/ci.yml` | `main` 向け Push / PR 時に Python 3.12 環境で `flake8`（重大エラー・テストスタイル）および `python -m pytest -v` を実行します。 |
| **Auto Approve PR** | `.github/workflows/auto-approve-pr.yml` | `auto-approve` ラベルが付与された同一リポジトリ・非ドラフト・オーナー作成 PR を `github-actions[bot]` 権限で自動承認します。 |
| **Supabase Keep-Alive** | `.github/workflows/supabase-keepalive.yml` | 6 時間ごとに Supabase REST API へ疎通リクエストを送信し、自動停止を防止します。 |

### Auto Approve PR の有効化手順

`auto-approve-pr.yml` を動作させるには、GitHub リポジトリ設定で以下のオプションを有効化してください。

1. リポジトリの **Settings → Actions → General** を開く。
2. **Workflow permissions** 欄で **Allow GitHub Actions to create and approve pull requests** にチェックを入れ、**Save** をクリックする。

※ `auto-approve-pr.yml` は `pull_request_target` イベントで動作するため、GitHub の仕様上 **初回導入 PR のマージ時点ではなく、`main` ブランチへマージされた後の次回 PR から** 有効化されます。また、フォーク PR・ドラフト PR・オーナー以外による作成/実行は `if` ガードで除外され、`actions/checkout` は使用しません。

## コマンド一覧

すべてのコマンドはスラッシュコマンド（`/`）として実装されています。

### ユーザー管理 (`/user`)
- `/user add` : ユーザーを登録します。
  - 引数: `riot_id` (Name#Tag または OPGGのURL), `discord_user` (任意: 表示名、ユーザー名、またはID)
  - ※ 自分の場合は `riot_id` のみ入力、他人の場合は `discord_user` オプションを使用します。
- `/user show` : 現在のサーバーに登録されているユーザー一覧を表示します。
- `/user del` : 指定した ID の登録を解除します。

### スケジュール管理 (`/schedule`)
定期レポートの送信設定を管理します。

- `/schedule show` : 現在のサーバーのスケジュール一覧を表示します。
- `/schedule add` : 新しい通知スケジュールを作成します。
  - 引数: `output_type` (table/graph), `time` (HH:MM), `channel` (here/ID), `period` (daily/weekly/monthly), `split` (True/False ※graphのみ)
- `/schedule edit` : 既存スケジュールの設定を変更します。
  - 引数: `output_type` (対象テーブルの指定), `schedule_id` (ID), `time`, `channel`, `period`, `split`
- `/schedule del` : 指定した形式と ID のスケジュールを削除します。
- `/schedule enable` / `/schedule disable` : スケジュールの有効/無効を切り替えます。

### 分析・レポート
- `/report` : 指定期間の集計レポート（表形式またはグラフ形式）を保存済みのDBデータから即座に生成・表示します（OP.GGへの新規取得は行いません）。
  - 引数: `period`（daily/weekly/monthly）, `output_type`（table/graph）, `split`（True/False）, `riot_id`（特定ユーザーのみ表示する場合）
  - ※ レポート生成時にデータ取得エラーが発生したユーザー（Riot ID変更など）がいれば、併せて通知されます。
- `/fetch <riot_id>` : 指定ユーザー（または `all`）の最新ランク情報を OP.GG から取得し、DB を更新します。
  - `all` を指定すると全ユーザーを並行更新します。失敗したユーザーは結果に表示されます。

### メンテナンス・その他 (`!`)
- `!ping` : Bot の応答確認を行います。
- `!sync` : スラッシュコマンドを現在のサーバーに強制同期します（管理者専用）。
- `!unsync` : サーバー固有のコマンド設定を削除します（管理者専用）。

## 仕様詳細

### データベース構造
- **users**: 登録ユーザー情報（サーバーID, Discord ID, Riot ID, PUUID）
- **rank_history**: ランク履歴（サーバーID, Discord ID, Riot ID, Tier, Rank, LP, Wins, Losses, 取得日時）
- **end_rank_history**: 日次最終ランク履歴（23:55時点のデータを保存。構造は `rank_history` と同等）
- **schedules_table**: 表形式の通知設定（サーバーID, 時間, チャンネル, 期間, 有効/無効）
- **schedules_graph**: グラフ形式の通知設定（サーバーID, 時間, チャンネル, 期間, 分割設定, 有効/無効）

※ すべてのテーブルには `server_id` が含まれ、サーバーごとにデータが隔離されています。

### データ取得フロー
1. **毎日 23:55**: 全サーバーの全ユーザーの OP.GG 更新リクエストを**並行送信**し、ランク情報を **`end_rank_history`** に保存します。
2. **定期レポート実行時**: レポート送信の直前に最新ランク情報を取得し、**`rank_history`** に保存します。レポート（表形式）では、前回取得時との比較が表示され、ヘッダーに取得時間が反映されます。表示される日付列は最大7日間で、直近2日間のみ取得時間が併記されます。
3. **手動更新 (`/fetch`)**: 実行時に **`rank_history`** として保存されます（同日に複数回実行した場合は最新のみ保持）。
