---
trigger: model_decision
description: Railway・Supabase・GitHub Actions によるデプロイ構成、環境変数方針、CI/CD パイプライン、障害時対応、schema.sql 変更方針。CI/CD・リリース・DB 変更時に適用。
---

# Deployment Policy

## 1. 目的

この文書は、LOLRanksSummary の本番運用・CI/CD・データベース初期化に関する方針を定義し、安全かつ再現性のあるリリースと運用を実現する。

## 2. 実行環境と構成

- **Development**: ローカル開発環境（`.env` で環境変数管理、Python 3.11+ / 3.12）。
- **Production**: Railway 上で常駐ワーカーとして稼働。
  - 起動コマンド: `Procfile`（`worker: python -m src.main`）
  - コンテナ定義: `Dockerfile`（`python:3.12-slim`、システム依存インストール、`requirements.txt` のみ導入、`CMD ["python", "-m", "src.main"]`）
  - ランタイム指定: `runtime.txt`（`python-3.12.8`）
- **Database**: Supabase（PostgreSQL）。Pooler（`6543` / `5432`）や Direct 接続の差異は `src/database.py` で制御する。

## 3. GitHub Actions ワークフロー一覧

- **CI（`.github/workflows/ci.yml`）**:
  - `main` 向け Push / PR 時に Python 3.12 環境で `requirements.txt`・`requirements-dev.txt` を導入し、`flake8`（重大エラー・テストスタイル）および `python -m pytest -v` を実行する。
  - 権限は最小権限（`permissions: contents: read`）。
- **Auto Approve PR（`.github/workflows/auto-approve-pr.yml`）**:
  - `pull_request_target` イベントで `auto-approve` ラベルが付与された同一リポジトリ・非ドラフト・オーナー作成 PR を `github-actions[bot]` 権限で自動承認する。
  - 権限は `permissions: pull-requests: write`。PR 側コードのチェックアウトは行わない。
- **Supabase Keep-Alive（`.github/workflows/supabase-keepalive.yml`）**:
  - 6 時間ごとに Supabase REST API へ疎通リクエストを送信し、Supabase Free プランの 7 日間非アクティブ自動停止を防止する。
  - 権限は空（`permissions: {}`）。Secrets（`SUPABASE_URL`, `SUPABASE_KEY`）を `env` 経由で受け取り、秘密値をログ出力しない。

## 4. デプロイ前チェック

- `python -m compileall -q src tests`、`flake8`、`python -m pytest -v` および CI（`.github/workflows/ci.yml`）がすべて成功している。
- 重大な既知不具合が未解決のまま残っていない。
- 必要な環境変数（`DISCORD_BOT_TOKEN`, `DATABASE_URL` または `PG*`, `DB_KEEPALIVE_INTERVAL_HOURS`, `DB_STATEMENT_CACHE_SIZE`, `TZ`）の差分と欠落がない。
- `requirements.txt` の更新がある場合、Railway のビルド（`Dockerfile`）に反映されることを確認している。
- `schema.sql` 変更時は冪等性と既存データ互換性を確認している。

## 5. リリース手順

1. PR がレビュー通過（`VERDICT: APPROVED`）および必須チェック通過・承認済みであることを確認する。
2. `main` ブランチへマージする（Railway の自動デプロイ設定に連動して本番反映）。
3. 本番反映後、Railway のログで DB 接続・Cog 読み込み・スラッシュコマンド同期・エラー有無を確認する。
4. 必要に応じて Discord 上で `!ping` や関連コマンドの動作確認を行う。

## 6. 障害時対応

- 障害検知時は、影響範囲（Bot 停止、通知遅延、DB 接続不可、OP.GG 取得失敗）を把握しログを確認する。
- Supabase の一時停止（HTTP 540 等）を検知した場合は Supabase Dashboard から Resume project を実行し、`.github/workflows/supabase-keepalive.yml` の手動実行で疎通回復を確認する。
- Railway デプロイ起因の障害は、直前正常コミットへのリバート PR または Railway 側ロールバックで復旧する。
- 復旧後は原因・対処・再発防止策を Issue または PR に記録する。

## 7. データベース変更の取り扱い

- 本リポジトリでは Bot 初回起動時に `schema.sql` を適用してテーブルを初期化する（`CREATE TABLE IF NOT EXISTS`）。
- 既存本番テーブルへの列追加・型変更・制約変更が必要な場合は、`CREATE TABLE IF NOT EXISTS` だけでは既存テーブルに反映されない点に注意し、後方互換を考慮した段階的な SQL 適用手順とロールバック手順を PR 本文・`README.md` に明記する。
- 破壊的変更（列削除・制約強化等）はバックアップ取得と移行確認を経て実施する。
