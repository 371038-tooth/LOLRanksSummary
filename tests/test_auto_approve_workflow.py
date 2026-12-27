from pathlib import Path
import re

import yaml


WORKFLOW_PATH = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "auto-approve-pr.yml"


def _load_workflow():
    assert WORKFLOW_PATH.exists(), f"{WORKFLOW_PATH} must exist"
    raw_bytes = WORKFLOW_PATH.read_bytes()
    assert not raw_bytes.startswith(b"\xef\xbb\xbf"), "Workflow file must not contain UTF-8 BOM"
    assert b"\r\n" not in raw_bytes, "Workflow file must use LF line endings, not CRLF"
    raw_text = raw_bytes.decode("utf-8")
    data = yaml.safe_load(raw_text)
    assert isinstance(data, dict)
    return raw_text, data


def _strip_parenthesized_groups(expr: str) -> str:
    depth = 0
    result = []
    for ch in expr:
        if ch == "(":
            depth += 1
        elif ch == ")":
            assert depth > 0, f"Unbalanced ')' in expression: {expr}"
            depth -= 1
        elif depth == 0:
            result.append(ch)
    assert depth == 0, f"Unbalanced '(' in expression: {expr}"
    return "".join(result)


def _split_top_level_and(expr: str) -> list[str]:
    parts = []
    buf = []
    depth = 0
    i = 0
    length = len(expr)
    while i < length:
        ch = expr[i]
        if ch == "(":
            depth += 1
            buf.append(ch)
            i += 1
        elif ch == ")":
            depth -= 1
            buf.append(ch)
            i += 1
        elif depth == 0 and expr[i:i + 2] == "&&":
            parts.append("".join(buf).strip())
            buf = []
            i += 2
        else:
            buf.append(ch)
            i += 1
    parts.append("".join(buf).strip())
    return parts


def _normalize_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def test_auto_approve_workflow_metadata_and_triggers():
    raw_text, data = _load_workflow()
    assert data.get("name") == "Auto Approve PR"

    run_name = data.get("run-name")
    assert isinstance(run_name, str)
    assert "github.event.pull_request.number" in run_name
    assert "github.event.pull_request.head.sha" in run_name
    for forbidden_expr in ("title", "body", "head.ref"):
        assert forbidden_expr not in run_name, f"Untrusted expression '{forbidden_expr}' found in run-name"

    triggers = data["on"] if "on" in data else data[True]
    assert isinstance(triggers, dict)
    assert set(triggers.keys()) == {"pull_request_target"}
    pr_target = triggers["pull_request_target"]
    assert isinstance(pr_target, dict)
    assert set(pr_target.get("types", [])) == {"opened", "synchronize", "labeled", "reopened"}

    assert data.get("permissions") == {"pull-requests": "write"}

    concurrency = data.get("concurrency")
    assert isinstance(concurrency, dict)
    assert "github.event.pull_request.number" in str(concurrency.get("group", ""))
    assert concurrency.get("cancel-in-progress") is False

    assert "actions/checkout" not in raw_text


def test_auto_approve_workflow_job_if_guards():
    _, data = _load_workflow()
    jobs = data.get("jobs")
    assert isinstance(jobs, dict) and len(jobs) == 1

    job = next(iter(jobs.values()))
    assert job.get("runs-on") == "ubuntu-latest"
    assert isinstance(job.get("timeout-minutes"), int)
    assert job["timeout-minutes"] > 0

    job_if = job.get("if")
    assert isinstance(job_if, str) and job_if.strip() != ""

    top_level_without_parens = _strip_parenthesized_groups(job_if)
    assert "||" not in top_level_without_parens, "Top-level '||' is forbidden outside parentheses in job if"

    conditions = [_normalize_ws(part) for part in _split_top_level_and(job_if)]
    expected_conditions = [
        "github.event.pull_request.head.repo.full_name == github.repository",
        "github.event.pull_request.draft == false",
        "github.event.pull_request.user.login == github.repository_owner",
        "github.actor == github.repository_owner",
        "contains(github.event.pull_request.labels.*.name, 'auto-approve')",
        "(github.event.action != 'labeled' || github.event.label.name == 'auto-approve')",
    ]
    assert len(conditions) == len(expected_conditions)
    assert set(conditions) == set(expected_conditions)


def test_auto_approve_workflow_step_security_and_script():
    _, data = _load_workflow()
    job = next(iter(data["jobs"].values()))
    steps = job.get("steps")
    assert isinstance(steps, list) and len(steps) == 1
    step = steps[0]

    env = step.get("env")
    assert isinstance(env, dict)
    for key in ("GH_TOKEN", "REPO", "PR_NUMBER", "HEAD_SHA"):
        assert key in env, f"Missing env key: {key}"

    run_script = step.get("run")
    assert isinstance(run_script, str)
    assert "${{" not in run_script, "Expression interpolation '${{' is forbidden inside run script"
    assert "set -euo pipefail" in run_script
    assert 'gh api "repos/${REPO}/pulls/${PR_NUMBER}" --jq \'.head.sha\'' in run_script
    assert "gh pr review" in run_script
    assert "--approve" in run_script
