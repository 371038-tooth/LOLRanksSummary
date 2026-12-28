---
trigger: always_on
description: Python コーディング規約、LOLRanksSummary 固有方針（JST/Matplotlib/cogs）、ブランチ戦略、コミット規約、ドキュメント更新規約、セキュリティ方針、ローカル整合性確認手順
---

# Development Policy

## 1. 目的

この文書は、LOLRanksSummary（Python Discord Bot）における実装品質と保守性を継続的に高めるための開発ポリシーを定義する。

## 2. コーディング規約

- 言語は Python 3.12 を基準とする（本番環境は `runtime.txt` および `Dockerfile` で 3.12 を指定。ローカル環境が Python 3.11+ の場合でも動作する互換記述を配慮する）。
- スタイルは PEP 8 に準拠する。
- 命名規則:
  - 変数・関数・モジュール: `snake_case`
  - クラス・型: `PascalCase`
  - 定数: `UPPER_SNAKE_CASE`（共有定数のみ）
- 型ヒントの利用を推奨する。
- 単一責任を原則とし、1 ファイル・1 関数に複数の責務を混在させない。
- ディレクトリ構成:
  - アプリケーション本体: `src/`（エントリーポイント `src/main.py`、データベース `src/database.py`、Cog `src/cogs/`、ユーティリティ `src/utils/`）
  - テストコード: `tests/`
- データベーススキーマ変更はリポジトリルートの `schema.sql` を更新し、`CREATE TABLE IF NOT EXISTS` 等で冪等性を確保する。
- 既存 `src/` のレガシーコードに対するスタイル警告は段階的に改善し、変更箇所および新規テスト（`tests/`）では PEP 8 準拠を徹底する。

## 3. LOLRanksSummary 固有開発方針

- 全てのタイムスタンプおよびスケジュール実行・レポート生成は `JST`（`Asia/Tokyo`）を基準にする。
- グラフ生成には `Matplotlib` のオブジェクト指向 API を使用し、スレッドセーフを確保する。
- `Matplotlib` のバックエンドは非 GUI 環境対応の `Agg` を使用する（`src/utils/graph_generator.py` と整合させる）。
- Discord スラッシュコマンド・プレフィックスコマンドの仕様を案内または変更する際は、推測せず必ず `src/cogs/` 配下の実装コードを確認する。
- Discord 向けメッセージ・Embed・エラー案内などのユーザー可視文言は日本語を基本とする。

## 4. ブランチ戦略

- `main` への直接コミットは禁止。
- 作業単位ごとにトピックブランチを作成する。
- ブランチ命名形式:
  - `<type>/<short-description>#<issue-number>`
  - 例: `feat/add-schedule-filter#123`
- `type` は以下から選択する: `feat`, `fix`, `refactor`, `docs`, `chore`, `style`, `test`。
- 長期間ブランチは避け、必要に応じて `main` を取り込んで乖離を減らす。

## 5. コミットメッセージ規約

- Conventional Commits を採用する。
- 基本形式: `<type>(<scope>): <日本語の要約>`
- 例:
  - `feat(scheduler): 日次レポート通知のリトライ処理を追加`
  - `fix(database): 接続タイムアウト時のフォールバックを修正`
- 1 コミット 1 意図を原則とする。
- 破壊的変更は本文またはフッターで明示する。

## 6. ドキュメント更新規約

- 実装変更によりコマンド・環境変数・CI/CD・運用仕様が変わる場合、`README.md` を同 PR で最新状態に更新する。
- 重要な設計判断は `README.md` または関連ポリシーに理由を残す。
- 運用ルール変更時は `.agents/rules/` の関連文書も同期して更新する。
- 実装計画や作業サマリーなどの文書は日本語で出力する。

## 7. セキュリティと機密情報

- 秘密情報（Discord Bot Token、DB 認証情報、API キー等）は絶対にコミットしない。
- 環境変数は `.env` ファイルで管理し、`python-dotenv` で読み込む（`.env` は `.gitignore` 済み）。
- 外部 API（Discord API、OP.GG、`opgg.py`）および PostgreSQL（`asyncpg`）連携時は、失敗時のフォールバック・リトライ・ログ方針（秘密値を出力しない）を実装に含める。
- 実行時ログ（`logs/`、`*.log`）はコミットしない。

## 8. ローカル整合性確認手順

### 8.1 標準検証コマンド

ローカル環境で Python コード・テスト・ワークフロー・依存関係を変更した際は、以下の標準コマンドで整合性を確認する。

```bash
python -m compileall -q src tests
python -m flake8 src tests --select=E9,F63,F7,F82 --show-source --statistics
python -m flake8 tests --max-line-length=120
python -m pytest -v
```

- パッケージ依存（`requirements.txt` または `requirements-dev.txt`）を変更した場合は、検証前に `pip install -r requirements.txt -r requirements-dev.txt` を実行するか、ユーザーへ実行手順を案内する。
- `requirements.txt` は本番実行用、`requirements-dev.txt` は開発・テスト・Lint 用として分離を維持する。
- `flake8` や `pytest` による検証後は、`git status --porcelain` が意図した変更のみ（マージ同期後は空）であることを確認する。

### 8.2 Bot プロセスの自動起動禁止

- 実装・レビュー・マージ後のローカル整合性確認のいずれにおいても、`python -m src.main` を **自動起動してはならない**（Discord への二重接続、本番データベースへの意図しない書き込み、定期通知の重複送信を防ぐため）。
- 完了報告では、Bot を自動起動しない方針と、動作確認が必要な場合は手動で `python -m src.main` を起動可能である旨を案内する。

### 8.3 エージェント別責務分離

- **`impl` / `pr` エージェント**: 依存関係変更時の更新案内およびセクション 8.1 のローカル整合性確認を担当する。
- **`review` エージェント**: 読取専用であるため、ファイル編集や状態変更を伴う処理を行わず、検証証跡の確認および再現確認（`compileall` / `flake8` / `pytest` 等、作業ツリーを汚さない読取確認）にとどめる。
