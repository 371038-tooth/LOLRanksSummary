from pathlib import Path
import re

import yaml


WORKFLOW_PATH = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "supabase-keepalive.yml"


def _load_workflow():
    assert WORKFLOW_PATH.exists(), f"{WORKFLOW_PATH} must exist"
    raw_bytes = WORKFLOW_PATH.read_bytes()
    assert b"\r\n" not in raw_bytes, "Workflow file must use LF line endings, not CRLF"
    raw_text = raw_bytes.decode("utf-8")
    data = yaml.safe_load(raw_text)
    assert isinstance(data, dict)
    return raw_text, data


def test_workflow_triggers_and_top_level_security():
    raw_text, data = _load_workflow()
    triggers = data["on"] if "on" in data else data[True]
    assert "schedule" in triggers
    assert triggers["schedule"] == [{"cron": "0 */6 * * *"}]
    assert "workflow_dispatch" in triggers

    assert data.get("permissions") == {}
    assert data.get("concurrency") == {
        "group": "supabase-keepalive",
        "cancel-in-progress": False,
    }
    assert "actions/checkout" not in raw_text


def test_workflow_job_security_and_curl_configuration():
    _, data = _load_workflow()
    jobs = data["jobs"]
    assert len(jobs) == 1
    job = next(iter(jobs.values()))
    assert isinstance(job.get("timeout-minutes"), int)
    assert job["timeout-minutes"] > 0

    steps = job["steps"]
    assert len(steps) == 1
    step = steps[0]

    env = step.get("env", {})
    assert env.get("SUPABASE_URL") == "${{ secrets.SUPABASE_URL }}"
    assert env.get("SUPABASE_KEY") == "${{ secrets.SUPABASE_KEY }}"

    run_script = step["run"]
    assert "${{ secrets." not in run_script
    assert "^https://" in run_script

    for forbidden_flag in ("-v", "--verbose", "-L", "--location", "--retry-all-errors"):
        assert re.search(rf"(?<![\w-]){re.escape(forbidden_flag)}(?![\w-])", run_script) is None, (
            f"Forbidden curl flag found: {forbidden_flag}"
        )


def test_workflow_request_and_error_handling():
    _, data = _load_workflow()
    job = next(iter(data["jobs"].values()))
    run_script = job["steps"][0]["run"]

    assert "/rest/v1/users?select=local_id&limit=1" in run_script
    assert 'SUPABASE_URL%"${SUPABASE_URL##*[!/]}"' in run_script
    assert "apikey: ${SUPABASE_KEY}" in run_script
    assert "Authorization: Bearer ${SUPABASE_KEY}" in run_script
    assert "sb_secret_" in run_script
    assert "sb_publishable_" in run_script

    for required_option in (
        "--proto '=https'",
        "--tlsv1.2",
        "--connect-timeout",
        "--max-time",
        "--retry",
        "--retry-delay",
    ):
        assert required_option in run_script

    assert 'if [[ -z "$SUPABASE_URL" ]]; then' in run_script
    assert 'if [[ -z "$SUPABASE_KEY" ]]; then' in run_script
    assert "::error::" in run_script
    assert "exit 1" in run_script
    assert "head -c 500" in run_script
    assert "^2[0-9]{2}$" in run_script
    assert "401" in run_script
    assert "403" in run_script
    assert "540" in run_script
    assert "trap 'rm -f \"$RESPONSE_FILE\"' EXIT" in run_script
