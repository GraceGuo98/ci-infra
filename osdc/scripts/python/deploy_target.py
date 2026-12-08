"""Bind deployment reads and writes to one verified, private EKS context."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from deployment_session import bind_target


def describe(name, region):
    result = subprocess.run(
        ["aws", "eks", "describe-cluster", "--name", name, "--region", region, "--output", "json"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    if result.returncode:
        if "(ResourceNotFoundException)" in result.stderr:
            return None
        raise ValueError("cannot verify target EKS cluster")
    cluster = json.loads(result.stdout)["cluster"]
    if (
        cluster["name"] != name
        or not cluster["endpoint"].startswith("https://")
        or not cluster["certificateAuthority"]["data"]
    ):
        raise ValueError("invalid target EKS identity")
    return cluster


def private_context(cluster_id):
    path = os.environ.get("KUBECONFIG", "")
    if (
        os.environ.get("OSDC_DEPLOY_KUBECONFIG_CLUSTER") != cluster_id
        or not path
        or os.pathsep in path
        or not Path(path).is_file()
    ):
        raise ValueError("a single private target kubeconfig is required")
    return path


def verify(cluster):
    result = subprocess.run(
        ["kubectl", "config", "view", "--minify", "--raw", "-o", "json"],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    # Never log this document: a kubeconfig can contain private credentials.
    config = json.loads(result.stdout)
    if len(config["clusters"]) != 1:
        raise ValueError("target kubeconfig must select exactly one cluster")
    actual = config["clusters"][0]["cluster"]
    if (
        actual.get("server", "").rstrip("/") != cluster["endpoint"].rstrip("/")
        or actual.get("certificate-authority-data") != cluster["certificateAuthority"]["data"]
        or actual.get("insecure-skip-tls-verify")
    ):
        raise ValueError("target API endpoint or CA does not match EKS; refusing cluster operations")


def target(cluster_id, name, region, *, prepare=False, allow_missing=False):
    path = private_context(cluster_id)
    verified = (
        Path(os.environ["OSDC_DEPLOY_SESSION"]) / "kubernetes-verified"
        if os.environ.get("OSDC_DEPLOY_SESSION")
        else None
    )
    if verified is not None:
        verified.unlink(missing_ok=True)
    cluster = describe(name, region)
    bind_target(cluster_id, name, region, cluster)
    if cluster is None:
        if allow_missing:
            return False
        raise ValueError("target EKS cluster does not exist")
    if prepare:
        # This deployment tree owns the file. Other deployments have different
        # files, so the shared operator kubeconfig lock is irrelevant here.
        env = dict(os.environ)
        for key in ("NO_PROXY", "no_proxy"):
            env[key] = env.get(key, "") + ",.eks.amazonaws.com"
        subprocess.run(
            [
                "aws",
                "eks",
                "update-kubeconfig",
                "--name",
                name,
                "--region",
                region,
                "--alias",
                name,
                "--kubeconfig",
                path,
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
            env=env,
        )
    verify(cluster)
    if verified is not None:
        verified.touch()
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "verify"])
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--cluster-name", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--allow-missing", action="store_true")
    args = parser.parse_args()
    try:
        target(
            args.cluster_id,
            args.cluster_name,
            args.region,
            prepare=args.command == "prepare",
            allow_missing=args.allow_missing,
        )
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f"ERROR: target context verification failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
