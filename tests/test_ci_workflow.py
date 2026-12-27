from pathlib import Path

import yaml


WORKFLOW_PATH = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "ci.yml"


def _load_workflow():
    assert WORKFLOW_PATH.exists(), f"{WORKFLOW_PATH} must exist"
    raw_bytes = WORKFLOW_PATH.read_bytes()
    assert not raw_bytes.startswith(b"\xef\xbb\xbf"), "Workflow file must not contain UTF-8 BOM"
    assert b"\r\n" not in raw_bytes, "Workflow file must use LF line endings, not CRLF"
    raw_text = raw_bytes.decode("utf-8")
    data = yaml.safe_load(raw_text)
    assert isinstance(data, dict)
    return raw_text, data


def test_ci_workflow_triggers_permissions_and_concurrency():
    raw_text, data = _load_workflow()
    triggers = data["on"] if "on" in data else data[True]
    assert isinstance(triggers, dict)
    assert set(triggers.keys()) == {"push", "pull_request"}
    assert triggers["push"] == {"branches": ["main"]}
    assert triggers["pull_request"] == {"branches": ["main"]}

    assert data.get("permissions") == {"contents": "read"}

    concurrency = data.get("concurrency")
    assert isinstance(concurrency, dict)
    group = concurrency.get("group")
    assert isinstance(group, str) and group.strip() != ""
    assert concurrency.get("cancel-in-progress") == "${{ github.event_name == 'pull_request' }}"

    assert "pull_request_target" not in raw_text
    assert "pull-requests: write" not in raw_text
    assert "secrets." not in raw_text


def test_ci_workflow_single_job_and_python_setup():
    _, data = _load_workflow()
    jobs = data.get("jobs")
    assert isinstance(jobs, dict) and len(jobs) == 1

    job = next(iter(jobs.values()))
    assert job.get("runs-on") == "ubuntu-latest"
    assert isinstance(job.get("timeout-minutes"), int)
    assert job["timeout-minutes"] > 0

    steps = job.get("steps")
    assert isinstance(steps, list) and len(steps) >= 3

    uses_list = [step.get("uses") for step in steps if isinstance(step, dict) and "uses" in step]
    assert "actions/checkout@v4" in uses_list
    assert "actions/setup-python@v5" in uses_list

    setup_python_step = next(step for step in steps if step.get("uses") == "actions/setup-python@v5")
    with_cfg = setup_python_step.get("with", {})
    assert str(with_cfg.get("python-version")) == "3.12"
    assert with_cfg.get("cache") == "pip"
    cache_dep_path = with_cfg.get("cache-dependency-path")
    assert isinstance(cache_dep_path, str)
    assert "requirements.txt" in cache_dep_path
    assert "requirements-dev.txt" in cache_dep_path


def test_ci_workflow_required_commands():
    _, data = _load_workflow()
    job = next(iter(data["jobs"].values()))
    run_blocks = [step["run"] for step in job["steps"] if isinstance(step, dict) and "run" in step]
    combined_run = "\n".join(run_blocks)

    for required_command in (
        "pip install -r requirements.txt -r requirements-dev.txt",
        "flake8 src tests --select=E9,F63,F7,F82 --show-source --statistics",
        "flake8 tests --max-line-length=120",
        "python -m pytest -v",
    ):
        assert required_command in combined_run, f"Missing command: {required_command}"
