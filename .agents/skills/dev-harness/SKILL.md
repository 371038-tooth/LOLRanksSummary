---
name: dev-harness
description: >-
  Use this skill when the user wants to run the full LOLRanksSummary development harness
  (issue -> plan -> impl -> review -> PR creation, automatic approval, safe
  auto-merge, branch cleanup, local main sync & local verification) from a standard
  agy session using specialized custom subagents with explicit per-agent model
  assignments.
---

# LOLRanksSummary Development Harness Launcher

通常セッションから `issue` → `plan` → `impl` → `review` → `pr`（自動承認・自動マージ・ブランチ整理・ローカル `main` 同期・ローカル整合性確認含む）の完全自動化フローを、各サブエージェント別のモデル指定付きでオーケストレーションするためのスキルです。

このスキルを実行するとき、あなた自身はオーケストレーターとして振る舞い、**直接コード編集やドキュメント修正を行わず**、`.agents/agents/` 配下のカスタムサブエージェントを `invoke_subagent` で順次呼び出してください。

## 各サブエージェントの実行モデル指定

`invoke_subagent` 呼び出し時は必ず `TypeName` と `Model` を以下の通りに指定してください。

| ステップ | `TypeName` | `Role` | `Model` | 役割 |
| --- | --- | --- | --- | --- |
| 1 | `issue` | `Issue Manager` | `Gemini Helium (High)` | 要件整理・調査・Issue 作成/改善 |
| 2 | `plan` | `Implementation Planner` | `Gemini Carbon (High)` | リポジトリ分析・実装計画策定 |
| 3 | `impl` | `TDD Implementer` | `Gemini Neon (High)` | TDD 実装・テスト・リファクタリング |
| 4 | `review` | `Critical Reviewer` | `Gemini Carbon (High)` | 批判的レビュー・`VERDICT` 判定 |
| 5 | `pr` | `PR Creator, Approver, and Merger` | `Gemini Hydrogen (Medium)` | コミット整理・PR 作成・自動承認・自動マージ・ブランチ整理・ローカル `main` 同期・ローカル整合性確認 |

- 上記の具体モデルが契約プラン等で利用不可の場合は、`issue` / `pr` に `flash`、`plan` / `impl` / `review` に `pro` を指定してフォールバックしてください。

## 実行手順

1. `update_steps` で 5 フェーズ（Issue 作成 → 実装計画 → TDD 実装 → コードレビュー → PR 作成・自動承認・自動マージ・同期・ローカル整合性確認）を登録する。
2. `invoke_subagent(TypeName="issue", Role="Issue Manager", Model="Gemini Helium (High)", Prompt=...)` でユーザーの要望を渡し、Issue を作成させる。
3. 返却された Issue 情報をもとに `invoke_subagent(TypeName="plan", Role="Implementation Planner", Model="Gemini Carbon (High)", Prompt=...)` で実装計画を策定させる。
4. Issue と実装計画をもとに `invoke_subagent(TypeName="impl", Role="TDD Implementer", Model="Gemini Neon (High)", Prompt=...)` で TDD 実装を実行させる。
5. 実装結果を `invoke_subagent(TypeName="review", Role="Critical Reviewer", Model="Gemini Carbon (High)", Prompt=...)` でレビューさせる。
6. レビュー結果を確認する:
   - `VERDICT: CHANGES_REQUESTED` の場合: `impl` へ修正指示（`send_message` または `invoke_subagent`）を出し、再度 `review` を実行する（最大 3 ラウンド。解消しない場合はユーザーへ相談する）。
   - `VERDICT: APPROVED` の場合: **ユーザーへの PR 承認確認を挟まず**、自動的に次ステップへ進む。
7. `invoke_subagent(TypeName="pr", Role="PR Creator, Approver, and Merger", Model="Gemini Hydrogen (Medium)", Prompt=...)` で Issue 番号・実装概要・`VERDICT: APPROVED` のレビュー結果、およびユーザーから明示的な検証指示がある場合はその指定を渡して、コミット・PR 作成・**自動承認・安全ガードレール検証・CI/承認待機・自動マージ・ブランチ整理・ローカル `main` 同期・ローカル整合性確認**を実行させる。
8. 最終結果として以下の必須 10 項目（`.agents/rules/review-policy.md` セクション 7.5.4 準拠）を日本語でユーザーへ報告する:
   1. Issue リンク
   2. 実装サマリー
   3. PR リンク
   4. 自動承認結果（承認方式・ステータス・承認者）
   5. マージ結果（成功 / 中断・失敗理由）
   6. マージ方式（`squash` / `merge` フォールバック / 未実行）
   7. マージコミット（SHA・日時 / 未実行時は `なし`）
   8. ブランチ整理結果（リモート・ローカル削除状況）
   9. ローカル `main` 同期結果（失敗・中断時は PR ステータス・失敗原因・該当チェック URL・手動対応手順）
   10. ローカル整合性確認結果（以下 5 要素を必須記載）
       - 実行有無（`実行` / `スキップ（判定理由・参照した変更ファイル範囲）` / `未実行（マージまたは同期未完了のため）`）
       - 実行コマンド一覧（例: `python -m compileall -q src tests`、`python -m flake8 src tests --select=E9,F63,F7,F82 --show-source --statistics`、`python -m flake8 tests --max-line-length=120`、`python -m pytest -v` / スキップ・未実行時は `なし`）
       - 依存関係・環境更新案内（`requirements.txt` / `requirements-dev.txt` / `runtime.txt` / `Dockerfile` 変更時は `pip install -r requirements.txt -r requirements-dev.txt` 等の案内 / 未変更時は `不要`）
       - 成否（`成功` / `スキップ` / `未実行` / `失敗` 時の原因・失敗コマンド・手動対応手順）
       - Bot 起動状態（`python -m src.main` を自動起動しない方針および必要に応じて手動起動可能である旨の案内）
