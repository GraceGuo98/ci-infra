"""Prepare immutable, private OpenTofu plans before disruptive maintenance."""

import argparse
import hashlib
import json
import os
import re
import shlex
import subprocess
from pathlib import Path

from deployment_session import configuration


def module_directory(name):
    for root in (Path(os.environ["OSDC_ROOT"]), Path(os.environ["OSDC_UPSTREAM"])):
        path = root / "modules" / name
        if path.is_dir():
            return path
    raise ValueError(f"module directory missing: {name}")


def paths(cluster, name):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
        raise ValueError("invalid module name")
    session, config = configuration(cluster)
    path = Path(os.environ["OSDC_UPSTREAM"]) / "modules/eks" if name == "base" else module_directory(name)
    directory = session / "plans" / name
    directory.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, TF_DATA_DIR=str(directory / "data"))
    return directory, path / "terraform", config, env


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def validate_plan(document):
    for resource in document.get("resource_changes", []):
        if resource.get("type") == "aws_eks_cluster" and "delete" in resource["change"]["actions"]:
            raise ValueError("ordinary maintenance cannot replace/destroy EKS; use an explicit migration procedure")


def prepare(cluster, name):
    directory, cwd, config, env = paths(cluster, name)
    if not (cwd / "main.tf").is_file():
        return
    metadata = directory / "metadata.json"
    plan = directory / "plan"
    if metadata.exists():
        if json.loads(metadata.read_text())["sha256"] != fingerprint(plan):
            raise ValueError("saved plan changed after preparation")
        return
    key = "base" if name == "base" else name
    subprocess.run(
        [
            "tofu",
            "init",
            "-reconfigure",
            f"-backend-config=bucket={config['state_bucket']}",
            f"-backend-config=key={cluster}/{key}/terraform.tfstate",
            f"-backend-config=region={os.environ['STATE_REGION']}",
            "-backend-config=dynamodb_table=ciforge-terraform-locks",
        ],
        cwd=cwd,
        env=env,
        check=True,
    )
    if name == "base":
        output = subprocess.check_output(
            ["uv", "run", str(Path(os.environ["OSDC_UPSTREAM"]) / "scripts/cluster-config.py"), cluster, "tfvars"],
            env=env,
            text=True,
        )
        variables = shlex.split(output)
    else:
        variables = [
            f"-var=cluster_name={config['cluster_name']}",
            f"-var=aws_region={config['region']}",
            f"-var=state_bucket={config['state_bucket']}",
            f"-var=cluster_id={cluster}",
        ]
    result = subprocess.run(
        ["tofu", "plan", "-lock-timeout=15m", *variables, f"-out={plan}", "-detailed-exitcode"], cwd=cwd, env=env
    )
    if result.returncode not in (0, 2):
        raise ValueError("planning failed before maintenance")
    show = subprocess.run(
        ["tofu", "show", "-json", str(plan)], cwd=cwd, env=env, capture_output=True, text=True, check=True
    )
    document = json.loads(show.stdout)  # never emit plan JSON: it may contain secrets
    validate_plan(document)
    outputs_change = any(change.get("actions") != ["no-op"] for change in document.get("output_changes", {}).values())
    if (
        name == "base"
        and os.environ.get("OSDC_FULL_DEPLOY") == "1"
        and (directory.parent.parent / "kubernetes-verified").exists()
        and outputs_change
    ):
        raise ValueError(
            "base outputs change: use confirmed base-only maintenance, then prepare downstream plans against the updated state"
        )
    metadata.write_text(
        json.dumps(
            {
                "sha256": fingerprint(plan),
                "changed": result.returncode == 2,
                "outputs_change": outputs_change,
                "target_arn": json.loads((directory.parent.parent / "target.json").read_text())["arn"],
            }
        )
    )


def apply(cluster, name):
    directory, cwd, _, env = paths(cluster, name)
    if not (cwd / "main.tf").is_file():
        return
    metadata = json.loads((directory / "metadata.json").read_text())
    plan = directory / "plan"
    if metadata["target_arn"] != json.loads((directory.parent.parent / "target.json").read_text())["arn"]:
        raise ValueError("confirmed plan belongs to a different physical target")
    if metadata["sha256"] != fingerprint(plan):
        raise ValueError("confirmed plan was overwritten; refusing apply")
    if metadata.get("applied"):
        return
    if metadata["changed"]:
        subprocess.run(["tofu", "apply", "-lock-timeout=15m", str(plan)], cwd=cwd, env=env, check=True)
    metadata["applied"] = True
    (directory / "metadata.json").write_text(json.dumps(metadata))


def preflight_sandbox(cluster):
    _, config = configuration(cluster)
    module = module_directory("agent-sandbox")
    model = config.get("agent_sandbox", {}).get("default_model_id")
    if not isinstance(model, str) or not model.strip():
        raise ValueError("agent_sandbox.default_model_id is required before maintenance")
    output = subprocess.check_output(["kubectl", "kustomize", str(module / "kubernetes/base")], text=True)
    import yaml

    documents = list(yaml.safe_load_all(output))
    for doc in documents:
        if doc and doc.get("kind") == "SandboxWarmPool" and doc["spec"].get("replicas") != 0:
            raise ValueError("nonzero candidate warm pool is unsupported; do not stop a live installation")

    # The public protocol applies to candidate overrides as well as live Pods.
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "modules/agent-sandbox/scripts/python"))
    from validate_upgrade import legacy_pods

    deployments = [
        doc
        for doc in documents
        if doc and doc.get("kind") == "Deployment" and doc["metadata"]["name"] == "sandbox-dispatcher"
    ]
    if len(deployments) != 1 or legacy_pods(
        {"items": [{"metadata": {"name": "candidate"}, "spec": deployments[0]["spec"]["template"]["spec"]}]}
    ):
        raise ValueError("candidate dispatcher is missing the supported drain protocol")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "apply", "preflight-sandbox"])
    parser.add_argument("cluster")
    parser.add_argument("module", nargs="?", default="base")
    args = parser.parse_args()
    if args.command == "preflight-sandbox":
        preflight_sandbox(args.cluster)
    else:
        (prepare if args.command == "prepare" else apply)(args.cluster, args.module)


if __name__ == "__main__":
    main()
