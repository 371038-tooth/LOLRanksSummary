---
trigger: model_decision
description: コードレビューの評価観点、重大度分類、チェックリスト、PR 自動承認基準、自動マージ基準、およびマージ・同期後のローカル整合性確認基準。コードレビューや PR 作成・承認・マージ・ローカル整合性確認時に適用。
---

# Review Policy

## 1. 目的

この文書は、LOLRanksSummary におけるコードレビューの評価観点、最低限のチェック基準、PR の自動承認基準、自動マージ基準・安全ガードレール、およびマージ・同期後のローカル整合性確認基準を統一する。

## 2. レビュー原則

- 変更内容だけでなく、変更による影響範囲を確認する。
- 指摘は再現可能な根拠と改善案を添えて行う。
- 人ではなくコードを対象に、建設的かつ具体的にコメントする。
- セキュリティ、信頼性、保守性を優先順位高く評価する。

## 3. 重大度分類

- Blocker: マージ不可。重大な不具合、セキュリティ問題、要件逸脱。
- Major: 可能な限り修正してからマージ。品質低下や将来障害の懸念。
- Minor: 任意修正。可読性や一貫性の改善提案。
- Nit: 軽微なスタイル指摘。

## 4. レビューチェックリスト

- 要件適合:
  - 仕様・Issue の目的を満たしているか。
  - 受け入れ条件が満たされているか。
- 設計:
  - 責務分離が適切か。
  - 既存アーキテクチャ（`src/cogs/`, `src/utils/`, `src/database.py`）との整合が取れているか。
- 実装品質:
  - PEP 8 準拠（特に変更箇所および `tests/`）、明確な命名、適切な型ヒントになっているか。
  - 重複ロジックや過剰な複雑性がないか。
  - 例外・エラー処理、タイムゾーン（`Asia/Tokyo`）、Matplotlib（オブジェクト指向 API + `Agg`）が適切か。
- テスト:
  - 正常系・異常系・境界値が考慮されているか。
  - 変更に対して十分な回帰テストがあるか。
- セキュリティ:
  - 認可漏れ・入力検証漏れ・ワークフローの式インジェクションや権限過剰がないか。
  - 秘密情報（`.env`、トークン、DB URL、API キー）を露出していないか。
- パフォーマンス:
  - 不要な再計算、過剰な DB クエリ、OP.GG への不必要な連続リクエストがないか。
- 運用:
  - ログ・エラー通知に必要な情報が確保されているか。
  - `README.md` 等のドキュメント更新が行われているか。

## 5. レビュー運用

- PR には目的、変更概要、確認手順、影響範囲を記載する。
- 1,000 行を超える大規模 PR は分割を推奨する。
- 指摘対応後は、対応内容と未対応理由を明記する。
- マージ前に CI（`.github/workflows/ci.yml`）の成功を確認する。

## 6. 自動承認基準

このハーネスでは、以下の全条件を満たした場合に PR の承認を自動で行う。

- `review` エージェントの判定が `VERDICT: APPROVED` であること。
- Blocker が 0 件であること。
- Major が 0 件であること（残存する場合は修正ループを完了すること）。
- 必須チェック（`compileall` / `flake8` / `pytest`）がすべて通過していること。
- PR がドラフトでないこと。

### 前提となる GitHub リポジトリ設定

- `.github/workflows/auto-approve-pr.yml` を動作させるには、対象リポジトリで以下の設定を有効化しておく必要がある:
  - **Settings → Actions → General → Workflow permissions → `Allow GitHub Actions to create and approve pull requests`**
- `.github/workflows/auto-approve-pr.yml` は `pull_request_target` イベントで動作するため、GitHub の仕様上、**ワークフローを初回導入する PR の実行時点では `main` に未反映であり発火しない**。初回導入 PR は直接承認または手動承認でマージし、`main` マージ後の次回 PR から自動承認ワークフローが有効になる。

### 自動承認の実行方式

1. `pr` エージェントが PR 作成後に自動で承認を実行する（`GH_APPROVER_TOKEN` がある場合は別レビュアー権限で `gh pr review --approve` を実行し、なければ現行認証で試行する）。
2. GitHub の自己承認制限（PR 作成者自身による Approve 不可）により CLI 承認が拒否された場合は、`auto-approve` ラベルを付与し、`.github/workflows/auto-approve-pr.yml`（`github-actions[bot]`）経由で自動承認を完了させる。

## 7. 自動マージ基準・安全ガードレール

### 7.1 必須前提条件（全 7 条件）

以下の **全 7 条件** を満たした場合のみ自動マージを実行する。1 件でも未達・異常なら実行しない。

1. **レビュー承認**: `review` 判定が `VERDICT: APPROVED`（Blocker 0 件・Major 0 件）。
2. **クリーンツリー**: `git status --porcelain` が空。
3. **PR 状態**: `state == "OPEN"`、`isDraft == false`、`baseRefName == "main"`。
4. **承認確定**:
   - 未解消の `CHANGES_REQUESTED` がないこと（`reviews` は `author.login` 別最新状態を `APPROVED` / `CHANGES_REQUESTED` / `DISMISSED` のみで判定し、`COMMENTED` で上書きしない）。
   - `reviewDecision == "CHANGES_REQUESTED"` または `"REVIEW_REQUIRED"` の場合は拒否する。
   - **ブランチ保護有効時**（`reviewDecision` が空文字以外を返す環境）: `reviewDecision == "APPROVED"` を必須とする。
   - **ブランチ保護なし `main` 環境**（`reviewDecision == ""` を返す場合がある）: `reviews` の `author.login` 別最新状態に `APPROVED` が存在し、かつ未解消の `CHANGES_REQUESTED` が 0 件であることを必須とする。
   - **`auto-approve` ラベル連携時**: 上記に加え、`author.login == "github-actions"`（UI 名 `github-actions[bot]`）の最新状態が `APPROVED` であることを必須とする。
5. **競合なし**: `mergeable == "MERGEABLE"` かつ `mergeStateStatus` が `CLEAN` または `HAS_HOOKS`。
   - 拒否: `DIRTY` / `BLOCKED` / `BEHIND` / `DRAFT` / `UNSTABLE`。`UNKNOWN` は最大 6 回（5 秒間隔）再計算待機し、未解消なら中断。
6. **CI・承認反映完了**: 初期待機 5 秒後、15 秒間隔・最大 10 分で `statusCheckRollup`、`gh run list --branch <headBranch> --commit <headRefOid>`、および（`auto-approve` 連携時は）`pull_request_target` ランを監視する。
   - `CheckRun`（大文字）: 待機 `QUEUED` / `IN_PROGRESS` / `WAITING` / `PENDING` / `REQUESTED`、完了 `COMPLETED`、成功 `SUCCESS` / `NEUTRAL` / `SKIPPED`、失敗 `FAILURE` / `CANCELLED` / `TIMED_OUT` / `ACTION_REQUIRED` / `STARTUP_FAILURE` / `STALE`。
   - `StatusContext`（`state` 大文字）: 待機 `PENDING` / `EXPECTED`、成功 `SUCCESS`、失敗 `FAILURE` / `ERROR`。
   - `gh run list` / REST API（小文字）: 待機 `queued` / `in_progress` / `waiting` / `pending` / `requested`、完了 `completed`、成功 `success` / `neutral` / `skipped`、失敗 `failure` / `cancelled` / `timed_out` / `action_required` / `startup_failure` / `stale`。
   - 失敗系は即停止・中断。進行中は完了待機（同一 `workflowName`・対象 SHA の `databaseId` / `id` 最大ランで判定）。
   - **直接 Approve 時のみ**: チェック・実行中ワークフロー各 0 件が追加 15 秒後も 0 件かつローカル CI 相当（`compileall` / `flake8` / `pytest`）通過済みなら明記して進行可。
   - **`auto-approve` 連携時**: `pull_request_target` では `headBranch` / `headSha` がベースブランチ側になる場合があるため、**REST API `gh api "repos/<owner>/<repo>/actions/workflows/auto-approve-pr.yml/runs?event=pull_request_target&per_page=30"`**（`pull_requests` 配列内の対象 PR 番号、または `display_title == "Auto Approve PR #<PR番号> @<headRefOid>"` で照合）および補助コマンド `gh run list --workflow "Auto Approve PR" --event pull_request_target --limit 20 --json databaseId,workflowName,displayTitle,status,conclusion,url,event,headBranch,headSha,createdAt` で最新ランを特定する。最新ランの `status == "completed"` かつ `conclusion == "success"`（`skipped` 不可）および条件 4 の承認確定（`github-actions` の `APPROVED`）が必須。
7. **SHA 一致**: マージ時の `headRefOid` が開始時と一致（`--match-head-commit <headRefOid>`）。

### 7.2 待機・ポーリング・リトライ方針

- 初期待機 **5 秒**（登録遅延回避）、監視 **15 秒間隔・最大 10 分**（承認・CI 共通）、`UNKNOWN` 再計算 **最大 6 回・5 秒間隔**、直接 Approve の 0 件再確認 **追加 15 秒**。
- 参照コマンド（`gh 2.88.1` 互換、`autoMergeAllowed` および無効な `--json` フィールドは使用しない）:
  - `gh pr view <PR番号> --json state,isDraft,baseRefName,headRefName,headRefOid,mergeable,mergeStateStatus,reviewDecision,reviews,statusCheckRollup,mergedAt,mergeCommit,number,url,labels`
  - `gh repo view --json squashMergeAllowed,mergeCommitAllowed,rebaseMergeAllowed,deleteBranchOnMerge,defaultBranchRef`
  - `gh api repos/<owner>/<repo> --jq '.allow_auto_merge'`
  - `gh run list --branch <headBranch> --commit <headRefOid> --json databaseId,workflowName,status,conclusion,url,event,headSha`
  - `gh run list --workflow "Auto Approve PR" --event pull_request_target --limit 20 --json databaseId,workflowName,displayTitle,status,conclusion,url,event,headBranch,headSha,createdAt`
  - `gh api "repos/<owner>/<repo>/actions/workflows/auto-approve-pr.yml/runs?event=pull_request_target&per_page=30"`

### 7.3 マージ方式と禁止事項

- 方式: `squashMergeAllowed == true` → `--squash`、`squashMergeAllowed == false` かつ `mergeCommitAllowed == true` → `--merge`、両方 `false` → 中断。
- `allow_auto_merge: false` 対応のため `--auto` 非必須で直接 `gh pr merge <PR番号> --squash --delete-branch --match-head-commit <headRefOid>`（フォールバック時は `--merge`）を実行。`allow_auto_merge: true` 時のみ `--auto` 併用可（`--delete-branch` / `--match-head-commit` 維持）。
- 禁止: `--admin` 等のバイパス、7 条件未達でのマージ、`Auto Approve PR` 失敗/`skipped` 無視、旧 `headRefOid` でのマージ。

### 7.4 ブランチ整理・ローカル同期と中断・報告ルール

- `gh pr view <PR番号> --json state,mergedAt,mergeCommit` で `state == "MERGED"` 確認（`--delete-branch` は `git pull` しない）。
- 同期: `git checkout main`（必要時）→ 同期前 `beforeMainSha` 記録 → `git pull --ff-only origin main` → 同期後 `afterMainSha` 記録 → `git fetch --prune`。
- 残存削除: `git ls-remote --heads origin <branch>` が空かつ `state == "MERGED"` 確認後に `git branch -d <branch>`（Squash 由来拒否時のみ `git branch -D <branch>`、`#` を含む名は PowerShell でクォート）。最終確認で `git status --porcelain` が空。
- 中断・報告: 失敗・タイムアウト・競合・権限不足・SHA 不一致・未コミット変更・`ff-only` pull 失敗時は中断し、PR 状態・原因・該当 URL・手動対応手順を日本語報告。

### 7.5 マージ・ローカル同期後のローカル整合性確認基準

マージ完了（`state == "MERGED"`）およびローカル `main` 同期（`git pull --ff-only origin main`・`git fetch --prune`・最終 `git status --porcelain` 空）の成功後に、以下の基準でローカル整合性確認の要否を判定する。実行手順は `.agents/rules/development-policy.md` セクション 8 を参照すること。

#### 7.5.1 変更ファイル一覧の取得方法

- **第一優先**: `gh pr view <PR番号> --json files`（`files[].path`）で取得する。
- **補助・代替**: `git checkout main` 後・`git pull --ff-only origin main` 前に記録した `beforeMainSha` と同期後の `afterMainSha` を用い、`git diff --name-only <beforeMainSha>..<afterMainSha>` で取得する。
- `git diff --name-only <beforeMainSha>..<afterMainSha>` を使う場合に `beforeMainSha == afterMainSha` または出力が空となったときは、誤スキップを防ぐため必ず `gh pr view <PR番号> --json files` へフォールバックし、それでも取得できない場合はセクション 7.5.2 に従い安全側に倒してローカル整合性確認を実行する。

#### 7.5.2 実行・スキップ・強制実行判定ルール

- **実行必須パス**（いずれか 1 件でも変更された場合は実行必須）:
  - `src/**`
  - `tests/**`
  - `schema.sql`
  - `requirements.txt`
  - `requirements-dev.txt`
  - `runtime.txt`
  - `Dockerfile`
  - `Procfile`
  - `.github/workflows/**`
  - `.agents/**`
- **安全側倒し・強制実行可**:
  - 変更ファイル一覧が取得できない場合、または判定が曖昧な場合は安全側に倒してローカル整合性確認を実行する。
  - **ユーザーから明示的な検証指示がある場合** は、スキップ対象パスのみの変更であっても強制実行できる。
- **スキップ可能**:
  - 上記の実行必須パスに一切該当しない場合のみ（例: `README.md`、`.gitignore` のみ）。
  - スキップ時は検証コマンドを実行せず、判定理由と参照した変更ファイル範囲を最終報告に記載する。

#### 7.5.3 失敗時中断・Git 状態保全ルール

- 検証コマンドの失敗や環境不足（`flake8` / `pytest` 未導入等）が発生した場合は、**`git reset` 等の Git 破壊操作を一切行わず** 安全に中断する。
- PR マージおよびローカル `main` 同期の完了ステータスと明確に区別し、失敗コマンド・原因・手動対応手順を日本語で報告する。
- 確認完了後も `python -m src.main` を自動起動してはならない。

#### 7.5.4 最終結果報告の必須 10 項目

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
