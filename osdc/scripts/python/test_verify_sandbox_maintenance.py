"""Server-side human approval, not a hardcoded paused flag, gates the workflow."""

import copy
import json
from types import SimpleNamespace

import pytest
import verify_sandbox_maintenance as policy
import yaml

SHA = "a" * 40
RUN = {"head_sha": SHA, "run_attempt": 2, "repository": {"full_name": "owner/repo"}}
REVIEW = {
    "state": "approved",
    "comment": policy.receipt("staging", SHA, "123", "2"),
    "environments": [{"name": policy.ENVIRONMENT}],
    "user": {"type": "User", "login": "maintainer"},
}


@pytest.mark.parametrize(
    "problem",
    [
        "missing",
        "rejected",
        "bot",
        "wrong-sha",
        "wrong-run",
        "wrong-attempt",
        "wrong-environment",
        "run-sha",
        "run-attempt",
        "run-repo",
        "malformed",
        "valid",
    ],
)
def test_only_current_human_maintenance_receipt_authorizes(problem, monkeypatch):
    run, review = copy.deepcopy(RUN), copy.deepcopy(REVIEW)
    pages = [[review]]
    if problem == "missing":
        pages = [[]]
    elif problem == "rejected":
        review["state"] = "rejected"
    elif problem == "bot":
        review["user"]["type"] = "Bot"
    elif problem == "wrong-sha":
        review["comment"] = review["comment"].replace(SHA, "b" * 40)
    elif problem == "wrong-run":
        review["comment"] = review["comment"].replace("run=123", "run=999")
    elif problem == "wrong-attempt":
        review["comment"] = review["comment"].replace("attempt=2", "attempt=1")
    elif problem == "wrong-environment":
        review["environments"] = [{"name": "unrelated"}]
    elif problem == "run-sha":
        run["head_sha"] = "b" * 40
    elif problem == "run-attempt":
        run["run_attempt"] = 1
    elif problem == "run-repo":
        run["repository"]["full_name"] = "another/repo"
    elif problem == "malformed":
        pages = [{}]
    monkeypatch.setattr(policy, "api", lambda repo, path, **kw: pages if path.endswith("approvals") else run)
    if problem == "valid":
        policy.authorize("owner/repo", "123", "2", SHA, "staging", policy.ENVIRONMENT)
    else:
        with pytest.raises(ValueError, match=r"approve|history|SHA"):
            policy.authorize("owner/repo", "123", "2", SHA, "staging", policy.ENVIRONMENT)


@pytest.mark.parametrize(
    ("repository", "run", "attempt", "sha", "env"),
    [
        ("bad", "1", "1", SHA, policy.ENVIRONMENT),
        ("owner/repo", "bad", "1", SHA, policy.ENVIRONMENT),
        ("owner/repo", "1", "bad", SHA, policy.ENVIRONMENT),
        ("owner/repo", "1", "1", "short", policy.ENVIRONMENT),
        ("owner/repo", "1", "1", SHA, "unprotected"),
    ],
)
def test_invalid_context_is_rejected_before_api(monkeypatch, repository, run, attempt, sha, env):
    monkeypatch.setattr(policy, "api", lambda *a, **kw: pytest.fail("must not call API"))
    with pytest.raises(ValueError, match="invalid maintenance"):
        policy.authorize(repository, run, attempt, sha, "staging", env)


@pytest.mark.parametrize(("enabled", "approved"), [(False, False), (True, False), (True, True)])
def test_cli_emits_pause_only_after_review(tmp_path, monkeypatch, enabled, approved):
    config = tmp_path / "clusters.yaml"
    config.write_text(yaml.safe_dump({"clusters": {"staging": {"modules": ["agent-sandbox"] if enabled else []}}}))
    monkeypatch.setattr(policy, "live_installation", lambda *a: False)
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    for key, value in {
        "GITHUB_REPOSITORY": "owner/repo",
        "GITHUB_RUN_ID": "123",
        "GITHUB_RUN_ATTEMPT": "2",
        "GITHUB_SHA": SHA,
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(
        policy.sys,
        "argv",
        [
            "policy",
            "--cluster",
            "staging",
            "--clusters-yaml",
            str(config),
            "--approval-environment",
            policy.ENVIRONMENT,
        ],
    )
    monkeypatch.setattr(
        policy,
        "api",
        lambda repo, path, **kw: ([[REVIEW]] if approved else [[]]) if path.endswith("approvals") else RUN,
    )
    assert policy.main() == int(enabled and not approved)
    if enabled and not approved:
        assert not output.exists()
    else:
        assert output.read_text() == ("paused=yes\n" if enabled else "paused=no\n")


def test_modules_fail_closed_and_api_pages_are_complete(tmp_path, monkeypatch):
    config = tmp_path / "bad"
    config.write_text("clusters: {staging: {modules: agent-sandbox}}")
    with pytest.raises(ValueError, match="module list"):
        policy.configured_sandbox(config, "staging")
    calls = []

    def run(args, **kw):
        calls.append(args)
        return SimpleNamespace(stdout=json.dumps([[REVIEW]]))

    monkeypatch.setattr(policy.subprocess, "run", run)
    assert policy.api("owner/repo", "123/approvals", pages=True) == [[REVIEW]]
    assert calls[0][-2:] == ["--paginate", "--slurp"]


@pytest.mark.parametrize("command_result", ["yes", "no", "broken"])
def test_live_inspection_uses_fail_closed_deployment_recipe(monkeypatch, command_result):
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        return SimpleNamespace(stdout=command_result)

    monkeypatch.setattr(policy.subprocess, "run", run)
    if command_result == "broken":
        with pytest.raises(ValueError, match="live sandbox"):
            policy.live_installation("staging")
    else:
        assert policy.live_installation("staging") == (command_result == "yes")
    assert calls == [["just", "_agent-sandbox-drain-check", "staging", "full", "inspect"]]


@pytest.mark.parametrize("review_only", [False, True])
def test_module_removed_cannot_remove_maintenance_authorization(tmp_path, monkeypatch, review_only):
    config = tmp_path / "clusters.yaml"
    config.write_text("clusters: {staging: {modules: []}}")
    monkeypatch.setattr(policy, "live_installation", lambda *a: True)
    monkeypatch.setattr(
        policy.sys,
        "argv",
        ["policy", "--cluster", "staging", "--clusters-yaml", str(config), "--approval-environment", policy.ENVIRONMENT]
        + (["--review-only"] if review_only else []),
    )
    for key in ("GITHUB_REPOSITORY", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_SHA"):
        monkeypatch.setenv(key, "fixture")

    def authorize(*a):
        raise ValueError("missing human approval")

    monkeypatch.setattr(policy, "authorize", authorize)
    assert policy.main() == 1
