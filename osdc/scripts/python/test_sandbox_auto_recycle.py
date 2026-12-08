"""Execute the real full-deploy recycle/taint branch with recording commands."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def run_branch(tmp_path):
    text = (ROOT / "justfile").read_text()
    # Keep both branches together: changing RECYCLE to skip deletion must not
    # silently opt a sandbox deployment into the subsequent runner taint action.
    block = text[text.index("    # Recycle Karpenter nodes if configured") : text.index("    # Run smoke tests:")]
    block = block.replace("{{CFG}}", "fixture-config.py")
    tools = tmp_path / "bin"
    tools.mkdir()
    calls = tmp_path / "calls"
    for name, source in {
        "uv": """
import os, sys
field = sys.argv[4]
if field == 'modules':
    if os.environ.get('FAIL_MODULE_QUERY'): sys.exit(42)
    print(os.environ['MODULE_LIST'])
else:
    print(os.environ['CONFIGURED_RECYCLE'])
""",
        "just": """
import os, sys
from pathlib import Path
with Path(os.environ['CALL_LOG']).open('a') as out:
    out.write(' '.join(sys.argv[1:]) + '\\n')
""",
    }.items():
        script = tools / name
        script.write_text(f"#!{sys.executable}\n" + source)
        script.chmod(0o755)

    def run(modules, *, recycle="true", taint="yes", input_text="", fail=False):
        env = {
            **os.environ,
            "PATH": f"{tools}:{os.environ['PATH']}",
            "CLUSTER": "fixture-cluster",
            "MODULE_LIST": "\n".join(modules),
            "CONFIGURED_RECYCLE": recycle,
            "OSDC_TAINT_NODES": taint,
            "CALL_LOG": str(calls),
            "DEPLOY_LOG_START": "fixture-start",
            "FAIL_MODULE_QUERY": "yes" if fail else "",
        }
        result = subprocess.run(
            ["bash", "-euo", "pipefail", "-c", "deploy_log_finish() { :; }\n" + block],
            env=env,
            input=input_text,
            capture_output=True,
            text=True,
            timeout=5,
        )
        return result, calls.read_text().splitlines() if calls.exists() else []

    return run


@pytest.mark.parametrize("modules", [("agent-sandbox",), ("arc", "agent-sandbox", "nodepools")])
@pytest.mark.parametrize("taint", ["yes", "ask"])
def test_sandbox_skips_auto_recycle_without_introducing_taint(run_branch, modules, taint):
    result, calls = run_branch(modules, taint=taint)
    assert result.returncode == 0, result.stderr
    assert calls == []
    assert "Skipping automatic all-node recycling" in result.stdout
    assert "Arrange node refresh separately" in result.stdout
    assert "Taint runner nodes?" not in result.stdout


@pytest.mark.parametrize("modules", [(), ("arc",), ("agent-sandbox-other",), ("prefix-agent-sandbox",)])
def test_other_clusters_keep_configured_auto_recycle(run_branch, modules):
    result, calls = run_branch(modules)
    assert result.returncode == 0, result.stderr
    assert calls == ["recycle-nodes fixture-cluster"]
    assert "Skipping automatic" not in result.stdout


@pytest.mark.parametrize("modules", [("agent-sandbox",), ("arc",)])
@pytest.mark.parametrize(
    ("taint", "input_text", "expected"), [("yes", "", True), ("no", "", False), ("ask", "y", True)]
)
def test_original_non_recycle_taint_choice_is_preserved(run_branch, modules, taint, input_text, expected):
    result, calls = run_branch(modules, recycle="false", taint=taint, input_text=input_text)
    assert result.returncode == 0, result.stderr
    assert calls == (["taint-nodes fixture-cluster"] if expected else [])


def test_failed_module_query_never_triggers_auto_recycle_or_taint(run_branch):
    result, calls = run_branch(("agent-sandbox",), fail=True)
    assert result.returncode == 42
    assert calls == []
