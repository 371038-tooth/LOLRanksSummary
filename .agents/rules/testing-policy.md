---
trigger: model_decision
description: テスト戦略（TDD Red-Green-Refactor）、pytest / pytest-asyncio / flake8、外部依存モック、PR時の必須チェック、テストデータ管理。テスト作成・実行・実装時に適用。
---

# Testing Policy

## 1. 目的

この文書は、LOLRanksSummary において変更に強いコードベースを維持するためのテスト戦略と品質基準を定義する。

## 2. テストフレームワークとツール

- テスト実行: `pytest`（`requirements-dev.txt` で管理）
- 非同期テスト: `pytest-asyncio`
- 静的チェック / スタイル確認: `flake8`（`requirements-dev.txt` で管理）
- 構文コンパイル確認: `python -m compileall -q src tests`

## 3. テストレベル

- Unit Test:
  - 対象: 純粋関数、日時計算（`Asia/Tokyo`）、ランク計算、バリデーション、設定値パース。
  - 目的: 仕様の最小単位を高速・安定に検証する。
- Integration Test:
  - 対象: `src/database.py`（モック化した `asyncpg` プール・トランザクション）、`src/cogs/` のジョブ登録・コマンド処理、GitHub Actions ワークフロー YAML 契約、`.agents/` ハーネス整合。
  - 目的: モジュール間および設定間の結合不整合を検出する。

## 4. テスト戦略

- 変更箇所に対して、失敗するテストを先に追加し、その後実装する（Red-Green-Refactor）。
- バグ修正時は再発防止テストを必ず追加する。
- 外部依存（Discord API、`opgg.py`、`asyncpg`、外部 HTTP 通信）はモックまたはスタブで制御し、ネットワークや本番 DB に依存しない再現性を確保する。
- 時間依存処理は固定時刻および `Asia/Tokyo`（JST）タイムゾーンを明示して検証する。
- GitHub Actions ワークフロー等の設定変更時は、トリガー・権限・セキュリティ条件・必須コマンドを検証する契約テストを追加・更新する。

## 5. CI 連携と必須チェック

CI（`.github/workflows/ci.yml`）および PR 作成前には、以下の全チェック通過を確認する。

1. `flake8 src tests --select=E9,F63,F7,F82 --show-source --statistics`
   - `src/` および `tests/` 全体の構文エラー・未定義名など重大エラーを必須 fail 対象とする。
   - 既存 `src/` のスタイル警告は段階的改善対象としてここではブロックしない。
2. `flake8 tests --max-line-length=120`
   - `tests/` 配下のコードスタイル準拠（最大行長 120 文字）を必須とする。
3. `python -m pytest -v`
   - 全テストの通過を必須とする。

## 6. カバレッジ方針

- 数値目標を画一的に追うのではなく、リスクの高い経路（DB 接続設定・リトライ・定期スケジュール登録・セキュリティ条件・エラーハンドリング）の分岐網羅を優先する。
- 新規機能には正常系と異常系（必要に応じて境界値）のテストを最低 1 件ずつ追加する。
- バグ修正には回帰テストを追加する。

## 7. テストデータ管理

- 共有テストデータは意図が分かる命名とする。
- 実在の Discord トークン・DB URL・API キー・個人情報は使用せず、ダミー値のみ使用する。
- テスト実行で一時ファイルやログを生成する場合は `tmp_path` 等を利用し、作業ツリーに残さない。
- Windows 環境で改行コードに依存するワークフロー契約テストを扱う場合、LF 改行の前提（Git の改行設定）に留意する。

## 8. 失敗時の対応

- Flaky テストは放置せず、原因調査と改善 Issue を作成する。
- 一時的にスキップする場合は理由・期限・再有効化条件を明記する。
