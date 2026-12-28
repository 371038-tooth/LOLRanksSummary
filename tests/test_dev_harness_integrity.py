from pathlib import Path
import re

import pytest
import yaml


REPO_ROOT = Path(__file__).resolve().parent.parent
AGENTS_DIR = REPO_ROOT / ".agents"

EXPECTED_AGENT_FILES = [
    ".agents/agents/impl/agent.md",
    ".agents/agents/issue/agent.md",
    ".agents/agents/orchestrator/agent.md",
    ".agents/agents/plan/agent.md",
    ".agents/agents/pr/agent.md",
    ".agents/agents/review/agent.md",
    ".agents/rules/deployment-policy.md",
    ".agents/rules/development-policy.md",
    ".agents/rules/review-policy.md",
    ".agents/rules/testing-policy.md",
    ".agents/skills/dev-harness/SKILL.md",
]

REQUIRED_AGENT_KEYS = {
    "name",
    "description",
    "mainAgent",
    "subagent",
    "model",
    "commandExecutionPolicy",
    "tools",
    "rules",
}

FORBIDDEN_TERMS = [
    ("KilnSD", re.escape("KilnSD")),
    ("KilnSD.sln", re.escape("KilnSD.sln")),
    ("KilnSD.App", re.escape("KilnSD.App")),
    (".NET", r"(?<![\w])\.NET\b"),
    ("dotnet", re.escape("dotnet")),
    ("DOTNET_ROOT", re.escape("DOTNET_ROOT")),
    ("global.json", re.escape("global.json")),
    ("--artifacts-path", re.escape("--artifacts-path")),
    ("AppContext.BaseDirectory", re.escape("AppContext.BaseDirectory")),
    ("TypeScript", re.escape("TypeScript")),
    ("React", re.escape("React")),
    ("Zod", re.escape("Zod")),
    ("camelCase", re.escape("camelCase")),
    ("supabase/migrations", re.escape("supabase/migrations")),
    ("supabase-keepalive.yml", re.escape("supabase-keepalive.yml")),
    ("Supabase Keep-Alive", re.escape("Supabase Keep-Alive")),
    ("SUPABASE_URL", re.escape("SUPABASE_URL")),
    ("SUPABASE_KEY", re.escape("SUPABASE_KEY")),
    ("DB_KEEPALIVE_INTERVAL_HOURS", re.escape("DB_KEEPALIVE_INTERVAL_HOURS")),
    ("DB_STATEMENT_CACHE_SIZE", re.escape("DB_STATEMENT_CACHE_SIZE")),
    ("Supabase REST API", re.escape("Supabase REST API")),
    ("360px", re.escape("360px")),
    ("shiny_colors", re.escape("shiny_colors")),
    ("situations.csv", re.escape("situations.csv")),
    ("CONTRIBUTING.md", re.escape("CONTRIBUTING.md")),
    ("AGENTS.md", re.escape("AGENTS.md")),
    (".env.local", re.escape(".env.local")),
    ("Type Check", re.escape("Type Check")),
    ("TypeCheck", re.escape("TypeCheck")),
    ("課金", re.escape("課金")),
    ("提案生成", re.escape("提案生成")),
    ("Staging", re.escape("Staging")),
    ("Feature Flag", re.escape("Feature Flag")),
    (".csproj", re.escape(".csproj")),
    ("Directory.Build", re.escape("Directory.Build")),
    ("Directory.Packages", re.escape("Directory.Packages")),
    ("nuget.config", re.escape("nuget.config")),
    ("worker/", re.escape("worker/")),
    ("notebooks/", re.escape("notebooks/")),
    ("samples/", re.escape("samples/")),
    ("ローカルリビルド", re.escape("ローカルリビルド")),
    ("通常出力先", re.escape("通常出力先")),
]


def _read_utf8_lf(path: Path) -> str:
    assert path.exists(), f"{path} must exist"
    raw = path.read_bytes()
    assert not raw.startswith(b"\xef\xbb\xbf"), f"{path} must not contain UTF-8 BOM"
    assert b"\r\n" not in raw, f"{path} must use LF line endings, not CRLF"
    return raw.decode("utf-8")


class _FrontmatterLoader(yaml.SafeLoader):
    """YAML loader preserving true/false booleans while keeping on/off as strings."""


_FrontmatterLoader.yaml_implicit_resolvers = {
    key: [
        (tag, regexp)
        for tag, regexp in resolvers
        if tag != "tag:yaml.org,2002:bool"
    ]
    for key, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_FrontmatterLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def _parse_frontmatter(text: str, path: Path) -> tuple[dict, str]:
    assert text.startswith("---\n"), f"{path} must start with YAML frontmatter"
    end_idx = text.find("\n---\n", 4)
    assert end_idx != -1, f"{path} must close YAML frontmatter with '---'"
    frontmatter_raw = text[4:end_idx]
    body = text[end_idx + 5:]
    parsed = yaml.load(frontmatter_raw, Loader=_FrontmatterLoader)
    assert isinstance(parsed, dict), f"{path} frontmatter must parse to a dict"
    return parsed, body


def _extract_ten_items(text: str) -> list[str]:
    lines = text.splitlines()
    start_idx = None
    for idx, line in enumerate(lines):
        if re.match(r"^\s*1\.\s+Issue リンク\s*$", line):
            start_idx = idx
            break
    assert start_idx is not None, "Could not find start of required 10-item report list"

    collected = []
    expected_num = 1
    idx = start_idx
    while idx < len(lines) and expected_num <= 10:
        line = lines[idx].strip()
        if re.match(rf"^{expected_num}\.\s+", line):
            collected.append(line)
            if expected_num == 10:
                sub_idx = idx + 1
                sub_items = []
                while sub_idx < len(lines) and len(sub_items) < 5:
                    sub_line = lines[sub_idx].strip()
                    if sub_line.startswith("- "):
                        sub_items.append(sub_line)
                        sub_idx += 1
                    else:
                        break
                assert len(sub_items) == 5, f"Expected 5 sub-items under item 10, got {len(sub_items)}"
                collected.extend(sub_items)
                break
            expected_num += 1
        elif line != "":
            raise AssertionError(f"Unexpected line while parsing item {expected_num}: {line}")
        idx += 1

    assert len(collected) == 15, f"Expected 10 items + 5 sub-items (15 lines), got {len(collected)}"
    return collected


def _extract_model_table(text: str) -> list[tuple[str, str, str, str]]:
    rows = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("|"):
            continue
        cells = [cell.strip().strip("`") for cell in stripped.strip("|").split("|")]
        if len(cells) >= 4 and cells[0] in {"1", "2", "3", "4", "5"}:
            rows.append((cells[0], cells[1], cells[2], cells[3]))
    assert len(rows) == 5, f"Expected 5 model table rows, got {len(rows)}"
    return rows


def test_agents_expected_file_set_exact_match():
    assert AGENTS_DIR.is_dir(), ".agents directory must exist"
    actual = sorted(
        path.relative_to(REPO_ROOT).as_posix()
        for path in AGENTS_DIR.rglob("*")
        if path.is_file()
    )
    assert actual == sorted(EXPECTED_AGENT_FILES)


@pytest.mark.parametrize("rel_path", EXPECTED_AGENT_FILES)
def test_agent_file_encoding_lf_and_frontmatter(rel_path: str):
    path = REPO_ROOT / rel_path
    text = _read_utf8_lf(path)
    meta, body = _parse_frontmatter(text, path)
    assert body.strip() != "", f"{rel_path} body must not be empty"

    if rel_path.startswith(".agents/rules/"):
        expected_trigger = "always_on" if path.name == "development-policy.md" else "model_decision"
        assert meta.get("trigger") == expected_trigger
        desc = meta.get("description")
        assert isinstance(desc, str) and desc.strip() != ""
    elif rel_path == ".agents/skills/dev-harness/SKILL.md":
        assert meta.get("name") == "dev-harness"
        desc = meta.get("description")
        assert isinstance(desc, str) and desc.strip() != ""
        assert "LOLRanksSummary" in desc
    elif rel_path.startswith(".agents/agents/"):
        agent_dir_name = path.parent.name
        assert REQUIRED_AGENT_KEYS.issubset(meta.keys())
        assert meta.get("name") == agent_dir_name
        assert isinstance(meta.get("description"), str) and meta["description"].strip() != ""
        if agent_dir_name == "orchestrator":
            assert meta.get("mainAgent") is True
            assert meta.get("subagent") is False
            assert meta.get("commandExecutionPolicy") == "off"
        else:
            assert meta.get("mainAgent") is False
            assert meta.get("subagent") is True
            assert meta.get("commandExecutionPolicy") == "auto"

        tools = meta.get("tools")
        assert isinstance(tools, list) and len(tools) > 0

        rules = meta.get("rules")
        assert isinstance(rules, list) and len(rules) > 0
        for rule_ref in rules:
            assert isinstance(rule_ref, str) and rule_ref.startswith("//.agents/rules/")
            target = REPO_ROOT / rule_ref.lstrip("/")
            assert target.is_file(), f"Rule reference does not exist: {rule_ref}"


@pytest.mark.parametrize("rel_path", EXPECTED_AGENT_FILES)
def test_agent_file_contains_no_forbidden_terms(rel_path: str):
    text = _read_utf8_lf(REPO_ROOT / rel_path)
    hits = [
        label
        for label, pattern in FORBIDDEN_TERMS
        if re.search(pattern, text, flags=re.IGNORECASE)
    ]
    assert hits == [], f"{rel_path} contains forbidden terms: {hits}"


def test_domain_specific_rules_integrated():
    dev_policy = _read_utf8_lf(REPO_ROOT / ".agents/rules/development-policy.md")
    for token in (
        "JST",
        "Asia/Tokyo",
        "Agg",
        "Matplotlib",
        "PEP 8",
        "README.md",
        "src/cogs",
        "schema.sql",
        ".env",
        "python-dotenv",
        "snake_case",
        "pytest",
        "flake8",
    ):
        assert token in dev_policy, f"development-policy.md missing: {token}"

    test_policy = _read_utf8_lf(REPO_ROOT / ".agents/rules/testing-policy.md")
    for token in (
        "pytest",
        "pytest-asyncio",
        "flake8",
        "opgg.py",
        "asyncpg",
        "Red-Green-Refactor",
        "Asia/Tokyo",
    ):
        assert token in test_policy, f"testing-policy.md missing: {token}"

    deploy_policy = _read_utf8_lf(REPO_ROOT / ".agents/rules/deployment-policy.md")
    for token in (
        "Railway",
        "Railway PostgreSQL",
        "DATABASE_URL",
        "Procfile",
        "Dockerfile",
        "runtime.txt",
        "schema.sql",
        "ci.yml",
        "auto-approve-pr.yml",
    ):
        assert token in deploy_policy, f"deployment-policy.md missing: {token}"

    review_policy = _read_utf8_lf(REPO_ROOT / ".agents/rules/review-policy.md")
    pr_agent = _read_utf8_lf(REPO_ROOT / ".agents/agents/pr/agent.md")
    for name, content in (("review-policy.md", review_policy), ("pr/agent.md", pr_agent)):
        for token in (
            "pull_request_target",
            "actions/workflows/auto-approve-pr.yml/runs",
            "reviewDecision",
            "github-actions",
        ):
            assert token in content, f"{name} missing: {token}"
        assert "--json pullRequests" not in content, f"{name} contains invalid '--json pullRequests'"

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    setting_text = "Allow GitHub Actions to create and approve pull requests"
    assert setting_text in review_policy
    assert setting_text in readme


def test_required_ten_item_report_matches_across_files():
    targets = [
        ".agents/rules/review-policy.md",
        ".agents/skills/dev-harness/SKILL.md",
        ".agents/agents/orchestrator/agent.md",
        ".agents/agents/pr/agent.md",
    ]
    extracted = {
        rel_path: _extract_ten_items(_read_utf8_lf(REPO_ROOT / rel_path))
        for rel_path in targets
    }
    baseline = extracted[targets[0]]
    for rel_path in targets[1:]:
        assert extracted[rel_path] == baseline, f"10-item report mismatch in {rel_path}"


def test_model_assignment_table_matches_skill_and_orchestrator():
    skill_text = _read_utf8_lf(REPO_ROOT / ".agents/skills/dev-harness/SKILL.md")
    orch_text = _read_utf8_lf(REPO_ROOT / ".agents/agents/orchestrator/agent.md")
    assert _extract_model_table(skill_text) == _extract_model_table(orch_text)


def test_supporting_repo_files_and_local_path_references():
    gitignore_lines = [
        line.strip()
        for line in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    ]
    assert "logs/" in gitignore_lines
    assert ".agent" in gitignore_lines
    assert ".agents/" not in gitignore_lines
    assert ".agents" not in gitignore_lines

    req_dev = (REPO_ROOT / "requirements-dev.txt").read_text(encoding="utf-8")
    assert re.search(r"(?m)^flake8(?:[>=<!~]|$)", req_dev) is not None

    ref_pattern = re.compile(
        r"`((?:\.agents|\.github|src|tests)/[A-Za-z0-9_./-]+|"
        r"README\.md|schema\.sql|Procfile|Dockerfile|runtime\.txt|"
        r"requirements\.txt|requirements-dev\.txt)`"
    )
    missing_refs = []
    for rel_path in EXPECTED_AGENT_FILES:
        text = _read_utf8_lf(REPO_ROOT / rel_path)
        for match in ref_pattern.finditer(text):
            ref = match.group(1)
            if "*" in ref or "<" in ref or ">" in ref:
                continue
            target = REPO_ROOT / ref.rstrip("/")
            if not target.exists():
                missing_refs.append((rel_path, ref))
    assert missing_refs == [], f"Missing local path references in .agents/: {missing_refs}"


def test_gitattributes_enforces_lf_for_workflows_and_agents():
    gitattributes_text = _read_utf8_lf(REPO_ROOT / ".gitattributes")
    lines = [
        line.strip()
        for line in gitattributes_text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert ".github/workflows/*.yml text eol=lf" in lines
    assert ".github/workflows/*.yaml text eol=lf" in lines
    assert ".agents/** text eol=lf" in lines
