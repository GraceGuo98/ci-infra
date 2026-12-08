"""Local deployment transaction: frozen config, physical EKS identity and owned files.

This is a single-maintainer workflow, not a distributed deployment lock. CI must
serialize the whole validation window and operators must exclude other hosts.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

import yaml


def digest(data):
    return hashlib.sha256(data).hexdigest()


def run(args):
    return subprocess.run(args, capture_output=True, text=True, timeout=60)


def freeze(directory, cluster, config, root, upstream):
    directory = Path(directory)
    source = Path(config).read_bytes()
    parsed = yaml.safe_load(source)
    if cluster not in parsed["clusters"]:
        raise ValueError("nested deployment changed to an unknown cluster")
    selected = parsed["clusters"][cluster]
    modules = selected.get("modules", [])
    if (
        not isinstance(modules, list)
        or any(not isinstance(m, str) for m in modules)
        or any(m == "base" or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", m) for m in modules)
    ):
        raise ValueError("invalid module configuration")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", cluster):
        raise ValueError("invalid cluster ID")
    meta = {
        "cluster": cluster,
        "config_hash": digest(source),
        "root": str(Path(root).resolve()),
        "upstream": str(Path(upstream).resolve()),
        "state_region": os.environ.get("STATE_REGION"),
    }
    path = directory / "session.json"
    if path.exists():
        if json.loads(path.read_text()) != meta:
            raise ValueError("nested deployment changed its frozen target/configuration")
    else:
        (directory / "clusters.yaml").write_bytes(source)
        (directory / "clusters.yaml").chmod(0o400)
        path.write_text(json.dumps(meta))


def configuration(cluster):
    directory = Path(os.environ["OSDC_DEPLOY_SESSION"])
    meta = json.loads((directory / "session.json").read_text())
    data = (directory / "clusters.yaml").read_bytes()
    if (
        meta["cluster"] != cluster
        or meta["config_hash"] != digest(data)
        or meta["state_region"] != os.environ.get("STATE_REGION")
    ):
        raise ValueError("deployment configuration identity changed")
    document = yaml.safe_load(data)
    selected = document["clusters"][cluster]

    def merge(default, override):
        result = dict(default)
        for key, value in override.items():
            if value is None and key in result:
                continue
            result[key] = (
                merge(result[key], value) if isinstance(result.get(key), dict) and isinstance(value, dict) else value
            )
        return result

    return directory, merge(document.get("defaults", {}), selected)


def base_identity(directory, bucket, key, region):
    path = directory / "state-inspection.json"
    try:
        result = run(["aws", "s3api", "get-object", "--bucket", bucket, "--key", key, "--region", region, str(path)])
        if result.returncode:
            if "(NoSuchKey)" in result.stderr:
                return None
            raise ValueError("cannot inspect original base state identity")
        state = json.loads(path.read_text())
        clusters = [
            i["attributes"]
            for r in state.get("resources", [])
            if r.get("type") == "aws_eks_cluster"
            for i in r.get("instances", [])
        ]
        if len(clusters) != 1 or not clusters[0].get("arn"):
            raise ValueError("existing base state does not establish one EKS identity; use explicit recovery")
        return clusters[0]
    finally:
        path.unlink(missing_ok=True)  # state can contain secrets; never log it


def bind_target(cluster_id, name, region, current):
    directory, config = configuration(cluster_id)
    if (config["cluster_name"], config["region"]) != (name, region):
        raise ValueError("physical target differs from the frozen configuration")
    result = run(["aws", "sts", "get-caller-identity", "--output", "json"])
    result.check_returncode()
    account = json.loads(result.stdout)["Account"]
    if not re.fullmatch(r"[0-9]{12}", account):
        raise ValueError("invalid AWS account identity")
    if os.environ.get("OSDC_EXPECTED_AWS_ACCOUNT", account) != account:
        raise ValueError("AWS identity differs from the independently selected deploy role/account")
    state = base_identity(
        directory,
        config["state_bucket"],
        f"{cluster_id}/base/terraform.tfstate",
        os.environ["STATE_REGION"],
    )
    if state is None and current is not None:
        raise ValueError("EKS exists without the expected base state; ordinary adoption is forbidden")
    if state is not None:
        arn = state["arn"]
        parts = arn.split(":", 5)
        if len(parts) != 6 or parts[2:5] != ["eks", region, account] or parts[5] != f"cluster/{name}":
            raise ValueError("candidate config/account would migrate or replace the original EKS")
        if current is None or current["arn"] != arn or current["endpoint"] != state["endpoint"]:
            raise ValueError("live EKS does not match its original base state")
    else:
        arn = f"arn:aws:eks:{region}:{account}:cluster/{name}"
        if os.environ.get("OSDC_EXPECTED_EKS_ARN") != arn:
            raise ValueError(
                "bootstrap needs an explicitly verified OSDC_EXPECTED_EKS_ARN; no state-based adoption exemption"
            )
    if os.environ.get("OSDC_EXPECTED_EKS_ARN", arn) != arn:
        raise ValueError("EKS ARN differs from independently specified target")
    identity = {
        "arn": arn,
        "endpoint": current["endpoint"] if current else None,
        "ca": current["certificateAuthority"]["data"] if current else None,
        "created": current.get("createdAt") if current else None,
    }
    pin = directory / "target.json"
    if pin.exists():
        previous = json.loads(pin.read_text())
        if previous != identity and not (
            previous["endpoint"] is None
            and previous["arn"] == arn
            and (directory / "plans/base/metadata.json").exists()
        ):
            raise ValueError("EKS incarnation changed during this deployment")
    lock_root = Path(os.environ.get("OSDC_MAINTENANCE_LOCK_ROOT", Path.home() / ".cache/osdc-maintenance"))
    lock_root.mkdir(parents=True, exist_ok=True)
    lock = lock_root / digest(arn.encode())
    try:
        lock.mkdir()
        (lock / "owner").write_text(str(directory))
    except FileExistsError:
        if not (lock / "owner").is_file() or (lock / "owner").read_text() != str(directory):
            raise ValueError("another local maintainer owns this physical target; do not overlap maintenance") from None
    (directory / "lock-path").write_text(str(lock))
    pin.write_text(json.dumps(identity))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    parser.add_argument("cluster")
    parser.add_argument("config")
    parser.add_argument("root")
    parser.add_argument("upstream")
    args = parser.parse_args()
    freeze(args.directory, args.cluster, args.config, args.root, args.upstream)


if __name__ == "__main__":
    main()
