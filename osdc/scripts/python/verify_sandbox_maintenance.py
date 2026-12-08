"""Require an actual, run-bound human maintenance review before CI deployment.

This does not pause producers or collect results. A protected-environment reviewer
must do those operations first, then attest for this cluster/SHA/run/attempt. An
unprotected/missing environment auto-starting the job has no review and fails closed.
"""

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

ENVIRONMENT = "osdc-sandbox-maintenance"


def receipt(cluster, sha, run_id, attempt):
    return f"sandbox-paused-and-collected cluster={cluster} sha={sha} run={run_id} attempt={attempt}"


def api(repository, path, *, pages=False):
    command = ["gh", "api", f"repos/{repository}/actions/runs/{path}"]
    if pages:
        command += ["--paginate", "--slurp"]
    answer = subprocess.run(command, capture_output=True, text=True, check=True, timeout=60)
    return json.loads(answer.stdout)


def authorize(repository, run_id, attempt, sha, cluster, environment):
    if (
        environment != ENVIRONMENT
        or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository)
        or not re.fullmatch(r"[a-f0-9]{40}", sha)
        or not str(run_id).isdigit()
        or not str(attempt).isdigit()
    ):
        raise ValueError("invalid maintenance approval context")
    run = api(repository, run_id)
    if run["head_sha"] != sha or run["run_attempt"] != int(attempt) or run["repository"]["full_name"] != repository:
        raise ValueError("maintenance approval is not for this workflow SHA and attempt")
    pages = api(repository, f"{run_id}/approvals", pages=True)
    if not isinstance(pages, list) or any(not isinstance(page, list) for page in pages):
        raise ValueError("invalid deployment review history")
    expected = receipt(cluster, sha, run_id, attempt)
    matches = [
        review
        for page in pages
        for review in page
        if review.get("comment", "").strip() == expected
        and any(e.get("name") == ENVIRONMENT for e in review.get("environments", []))
    ]
    if any(review.get("state") == "rejected" for review in matches) or not any(
        review.get("state") == "approved"
        and review.get("user", {}).get("type") == "User"
        and review["user"].get("login")
        for review in matches
    ):
        raise ValueError(f"pause submitters and collect results, then approve {ENVIRONMENT} with comment: {expected}")


def configured_sandbox(path, cluster):
    config = yaml.safe_load(Path(path).read_text())
    modules = config["clusters"][cluster].get("modules", [])
    if not isinstance(modules, list) or any(not isinstance(module, str) for module in modules):
        raise ValueError("invalid selected module list")
    return "agent-sandbox" in modules


def live_installation(cluster):
    # The recipe verifies the private target and uses the same selected gate as
    # deployment. A missing consumer gate, failed inventory or bad output is fatal.
    answer = subprocess.run(
        ["just", "_agent-sandbox-drain-check", cluster, "full", "inspect"],
        capture_output=True,
        text=True,
        check=True,
        timeout=240,
    ).stdout.strip()
    if answer not in {"yes", "no"}:
        raise ValueError("invalid live sandbox inventory result")
    return answer == "yes"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--clusters-yaml", default=os.environ.get("CLUSTERS_YAML", "clusters.yaml"))
    parser.add_argument(
        "--review-only", action="store_true", help="Pre-AWS review validation only; never a live-state exemption"
    )
    parser.add_argument("--approval-environment", default="")
    args = parser.parse_args()
    try:
        configured = configured_sandbox(args.clusters_yaml, args.cluster)
        if args.review_only:
            # The protected staging approval is required even after module removal.
            paused = bool(args.approval_environment) or configured
        else:
            live = live_installation(args.cluster)  # do not short-circuit on candidate config
            paused = live or configured
        if paused:
            authorize(
                os.environ["GITHUB_REPOSITORY"],
                os.environ["GITHUB_RUN_ID"],
                os.environ["GITHUB_RUN_ATTEMPT"],
                os.environ["GITHUB_SHA"],
                args.cluster,
                args.approval_environment,
            )
        # This value is emitted only after verifying the server-side human review.
        # It is never a hardcoded workflow claim that the producers were paused.
        result = "paused=yes\n" if paused else "paused=no\n"
        if output := os.environ.get("GITHUB_OUTPUT"):
            with Path(output).open("a") as stream:
                stream.write(result)
        else:
            print(result, end="")
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError, subprocess.SubprocessError) as exc:
        print(f"ERROR: sandbox maintenance is not authorized: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
