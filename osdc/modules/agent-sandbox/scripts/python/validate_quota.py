"""Deployment preflight for agent-sandbox's declared namespace resource budget.

Input is a final Kustomize render (stdin or a file), not a live cluster snapshot.
Steady full load including one routine JWKS refresh is required by default. Other scenarios are diagnostics until
explicitly selected with --require-scenario; none is an upper bound on runtime use.
No quota is changed. This is deliberately a validator for this module, not a generic
Kubernetes admission simulator: unsupported accounting features fail explicitly.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import astuple, dataclass
from decimal import Decimal, localcontext
from pathlib import Path
from typing import TextIO

import yaml

# Existing daemonset_overhead helpers truncate fractions; lightkube's quantity parser
# rounds to 0.001. Neither meets this preflight's exact-integer contract. Keep this
# small parser local rather than changing those tools' established semantics.
QUANTITY = re.compile(r"(\d+(?:\.\d*)?|\.\d+)(m|Ki|Mi|Gi|Ti|Pi|Ei|k|M|G|T|P|E)?")
BYTE_UNITS = {
    "": 1,
    **{f"{u}i": 1024**i for i, u in enumerate("KMGTPE", 1)},
    **{u: 1000**i for i, u in enumerate("kMGTPE", 1)},
}
DIMENSION_FIELDS = {
    "pods": "pods",
    "requests.cpu": "cpu_requests",
    "limits.cpu": "cpu_limits",
    "requests.memory": "memory_requests",
    "limits.memory": "memory_limits",
    "requests.ephemeral-storage": "storage_requests",
    "limits.ephemeral-storage": "storage_limits",
}
DIMENSIONS = tuple(DIMENSION_FIELDS)
# One registry governs both CLI choices and default gates. The termination scenarios
# cover one complete old generation; repeated rollovers/GC backlog remain unbounded.
SCENARIOS = {
    "steady": True,
    "steady-refresh": True,
    "dispatcher-refresh": False,
    "refresh-overlap": False,
    "dispatcher-termination": False,
    "all-rollouts": False,
    "rollout-task-capacity": False,
    "unreclaimed-sandbox": False,
}
OPTIONAL_SCENARIOS = tuple(name for name, required in SCENARIOS.items() if not required)
GENERATION_SCENARIOS = frozenset({"dispatcher-termination", "all-rollouts", "rollout-task-capacity"})


def _quantity(value: str | int, units: dict[str, int]) -> int:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"quantity must be a string or integer (quote decimals): {value!r}")
    text = str(value)
    match = QUANTITY.fullmatch(text)
    if len(text) > 100 or not match or (match[2] or "") not in units:
        raise ValueError(f"unsupported non-negative quantity: {value!r}")
    with localcontext() as context:
        context.prec = max(28, len(text) + 24)
        result = Decimal(match[1]) * units[match[2] or ""]
    if result != result.to_integral_value() or result > 2**63 - 1:
        raise ValueError(f"quantity must convert exactly to an integer within int64: {value!r}")
    return int(result)


def parse_cpu(value: str | int) -> int:
    """CPU cores or millicpu -> integer millicpu; reject sub-millicpu precision."""
    return _quantity(value, {"": 1000, "m": 1})


def parse_bytes(value: str | int) -> int:
    """Memory/storage -> integer bytes, with decimal SI or binary SI suffixes."""
    return _quantity(value, BYTE_UNITS)


def _count(value, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{label} must be a non-negative integer")
    return value


@dataclass(frozen=True)
class Resources:
    pods: int = 0
    cpu_requests: int = 0
    cpu_limits: int = 0
    memory_requests: int = 0
    memory_limits: int = 0
    storage_requests: int = 0
    storage_limits: int = 0

    def __add__(self, other: Resources) -> Resources:
        return Resources(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))

    def __mul__(self, count: int) -> Resources:
        return Resources(*(value * count for value in astuple(self)))

    def budget(self) -> dict[str, int]:
        return {dimension: getattr(self, field) for dimension, field in DIMENSION_FIELDS.items()}

    def maximum(self, other: Resources) -> Resources:
        """Componentwise bound for a shared pool that can still hand out either template."""
        return Resources(
            **{field: max(getattr(self, field), getattr(other, field)) for field in DIMENSION_FIELDS.values()}
        )


def pod_resources(spec: dict) -> Resources:
    """Sum ordinary containers. Reject features requiring additional admission rules.

    Missing CPU/memory requests inherit their limits, as in Kubernetes. Missing both
    storage entries contributes zero *declared* storage to quota (e.g. sigv4-proxy),
    not zero actual disk use. A supplied storage request must also have a limit.
    """
    for field in ("initContainers", "overhead", "resources", "ephemeralContainers"):
        if spec.get(field):
            raise ValueError(f"unsupported Pod accounting field: {field}")
    containers = spec.get("containers")
    if not isinstance(containers, list) or not containers:
        raise ValueError("Pod must have containers")
    total = Resources(pods=1)
    for container in containers:
        resources = container.get("resources", {})
        requests, limits = resources.get("requests", {}), resources.get("limits", {})
        values = {}
        for name, parser in (("cpu", parse_cpu), ("memory", parse_bytes), ("ephemeral-storage", parse_bytes)):
            if name not in limits and (name != "ephemeral-storage" or name in requests):
                raise ValueError(f"container {container.get('name')}: explicit {name} limit required")
            limit = parser(limits.get(name, 0))
            request = parser(requests.get(name, limits.get(name, 0)))
            if request > limit:
                raise ValueError(f"container {container.get('name')}: {name} request exceeds limit")
            values[DIMENSION_FIELDS[f"requests.{name}"]] = request
            values[DIMENSION_FIELDS[f"limits.{name}"]] = limit
        total += Resources(**values)
    return total


def surge_count(spec: dict) -> int:
    """Deployment defaults: RollingUpdate, 25% maxSurge rounded up."""
    replicas = _count(spec.get("replicas", 1), "Deployment replicas")
    strategy = spec.get("strategy", {})
    kind = strategy.get("type", "RollingUpdate")
    if kind == "Recreate":
        return 0
    if kind != "RollingUpdate":
        raise ValueError(f"unsupported Deployment strategy: {kind}")
    surge = strategy.get("rollingUpdate", {}).get("maxSurge", "25%")
    if isinstance(surge, str) and re.fullmatch(r"\d+%", surge):
        return (replicas * int(surge[:-1]) + 99) // 100
    # Scaling to zero must not hide an invalid rollout configuration.
    surge = _count(surge, "maxSurge")
    return surge if replicas else 0


@dataclass(frozen=True)
class Report:
    slots: int
    warm_pods: int
    quotas: dict[str, Resources]
    scenarios: dict[str, Resources]
    generations: dict[str, Resources]
    task: Resources
    pools: dict[str, tuple[Resources, int]]
    pool_refs: dict[str, str]
    warm: Resources
    refresh: Resources


def analyze(
    documents: list[dict],
    namespace: str = "ai-sandbox",
    extra_sandboxes: int = 1,
    *,
    previous_documents: list[dict] | None = None,
) -> Report:
    """Extract this module's rendered resources and derive independent budget scenarios.

    Workload names identify the runtime contract (kube.WARM_POOL and deploy.sh's
    refresher); resource sizes, replicas, cap and surge values all come from input.
    Unrelated namespaces (including agent-sandbox-system) never enter this budget.
    """
    _count(extra_sandboxes, "extra sandboxes")
    objects = {}
    runtime_classes = {}
    for doc in documents:
        if not isinstance(doc, dict) or not isinstance(doc.get("metadata"), dict):
            raise ValueError("expected rendered Kubernetes objects with metadata")
        kind, meta = doc["kind"], doc["metadata"]
        if kind == "RuntimeClass":
            runtime_classes[meta["name"]] = doc
        if meta.get("namespace") != namespace:
            if "namespace" not in meta and kind in {
                "Deployment",
                "CronJob",
                "ResourceQuota",
                "SandboxWarmPool",
                "SandboxTemplate",
                "Pod",
                "Job",
                "StatefulSet",
                "DaemonSet",
                "ReplicaSet",
                "HorizontalPodAutoscaler",
                "LimitRange",
            }:
                raise ValueError(f"{kind}/{meta['name']}: explicit namespace required")
            continue
        key = (kind, meta["name"])
        if key in objects:
            raise ValueError(f"duplicate object: {kind}/{meta['name']}")
        objects[key] = doc

    def required(kind, name):
        if (kind, name) not in objects:
            raise ValueError(f"missing {kind}/{name} in namespace {namespace}")
        return objects[kind, name]["spec"]

    def pod(spec, *, producer=False):
        if spec.get("serviceAccountName") == "sandbox-dispatcher" and not producer:
            raise ValueError("additional dispatcher workload needs explicit task-capacity accounting")
        runtime = spec.get("runtimeClassName")
        if runtime and (runtime not in runtime_classes or runtime_classes[runtime].get("overhead")):
            raise ValueError(f"RuntimeClass/{runtime}: include the class without overhead or extend accounting")
        return pod_resources(spec)

    # This single-pool model supports one declared task-producing identity. A
    # differently labelled workload or a second RBAC identity must not disappear
    # into infrastructure demand. External RBAC/live workloads remain outside this
    # offline input, as do controller generations not present in the supplied render.
    for (kind, name), doc in objects.items():
        if kind == "Role":
            creates_claims = any(
                {"create", "*"}.intersection(rule.get("verbs", []))
                and {"sandboxclaims", "*"}.intersection(rule.get("resources", []))
                and {"extensions.agents.x-k8s.io", "*"}.intersection(rule.get("apiGroups", []))
                for rule in doc.get("rules", [])
            )
            if creates_claims and name != "sandbox-dispatcher":
                raise ValueError(f"Role/{name}: additional task producer needs explicit accounting")
        if kind == "RoleBinding" and doc.get("roleRef", {}).get("name") == "sandbox-dispatcher":
            expected = [{"kind": "ServiceAccount", "name": "sandbox-dispatcher", "namespace": namespace}]
            if doc.get("roleRef", {}).get("kind") != "Role" or doc.get("subjects") != expected:
                raise ValueError(f"RoleBinding/{name}: unsupported task-producing identity")

    quotas = {}
    deployments = {}
    pools = {}
    pool_refs = {}
    cron = None
    # Ignore only known non-workload resources. New controllers/CRs must not silently
    # disappear from a budget that would then falsely pass.
    passive = {
        "Service",
        "ConfigMap",
        "Secret",
        "ServiceAccount",
        "Role",
        "RoleBinding",
        "NetworkPolicy",
        "PodDisruptionBudget",
        "SandboxTemplate",
    }
    for (kind, name), doc in objects.items():
        spec = doc.get("spec", {})
        if kind == "ResourceQuota":
            if spec.get("scopes") or spec.get("scopeSelector"):
                raise ValueError(f"ResourceQuota/{name}: scoped quotas are unsupported")
            hard = spec["hard"]
            missing, extra = set(DIMENSIONS) - hard.keys(), hard.keys() - set(DIMENSIONS)
            if missing or extra:
                raise ValueError(
                    f"ResourceQuota/{name}: missing dimensions {sorted(missing)}, unsupported dimensions {sorted(extra)}"
                )
            pods = hard["pods"]
            if isinstance(pods, bool) or not isinstance(pods, (str, int)) or not re.fullmatch(r"\d+", str(pods)):
                raise ValueError(f"ResourceQuota/{name}: pods must be a non-negative integer")
            quotas[name] = Resources(
                pods=int(pods),
                **{
                    DIMENSION_FIELDS[key]: parse_cpu(hard[key]) if key.endswith(".cpu") else parse_bytes(hard[key])
                    for key in DIMENSIONS
                    if key != "pods"
                },
            )
        elif kind == "Deployment":
            if name != "sandbox-dispatcher" and (
                spec.get("template", {}).get("metadata", {}).get("labels", {}).get("app") == "sandbox-dispatcher"
                or spec.get("template", {}).get("spec", {}).get("serviceAccountName") == "sandbox-dispatcher"
            ):
                raise ValueError(f"Deployment/{name}: additional dispatcher needs explicit task-capacity accounting")
            deployments[name] = (
                pod(spec["template"]["spec"], producer=name == "sandbox-dispatcher"),
                _count(spec.get("replicas", 1), "Deployment replicas"),
                surge_count(spec),
            )
        elif kind == "SandboxWarmPool":
            pool_refs[name] = spec["sandboxTemplateRef"]["name"]
            template = required("SandboxTemplate", spec["sandboxTemplateRef"]["name"])
            if "replicas" not in spec:
                raise ValueError(f"SandboxWarmPool/{name}: explicit replicas required (CRD defaults to 1)")
            pools[name] = (pod(template["podTemplate"]["spec"]), _count(spec["replicas"], "WarmPool replicas"))
        elif kind == "CronJob":
            job = spec["jobTemplate"]["spec"]
            if name != "jwks-refresher" or spec.get("concurrencyPolicy") != "Forbid" or job.get("parallelism", 1) != 1:
                raise ValueError("only jwks-refresher with Forbid and parallelism=1 is modeled")
            cron = pod(job["template"]["spec"])
        elif kind not in passive:
            raise ValueError(f"unsupported namespace resource: {kind}/{name}; extend quota accounting")
    if not quotas:
        raise ValueError(f"missing ResourceQuota in namespace {namespace}")
    dispatcher = required("Deployment", "sandbox-dispatcher")
    containers = dispatcher["template"]["spec"]["containers"]
    container = next((c for c in containers if c["name"] == "dispatcher"), None)
    if container is None:
        raise ValueError("Deployment/sandbox-dispatcher: missing dispatcher container")
    env = container.get("env", [])
    caps = [entry.get("value") for entry in env if entry["name"] == "MAX_CONCURRENT_TASKS"]
    if len(caps) != 1 or not isinstance(caps[0], str) or not re.fullmatch(r"[1-9]\d*", caps[0]):
        raise ValueError("MAX_CONCURRENT_TASKS must be one explicit positive integer env value")
    cap = int(caps[0])
    if "sandbox-task" not in pools:
        raise ValueError("missing SandboxWarmPool/sandbox-task (dispatcher kube.WARM_POOL)")
    if cron is None:
        raise ValueError("missing CronJob/jwks-refresher (deploy.sh creates a refresh Job)")
    dispatcher_pod, replicas, surge = deployments["sandbox-dispatcher"]
    slots = cap * replicas
    task = pools["sandbox-task"][0]
    standing = sum((p * n for p, n, _ in deployments.values()), Resources())
    warm = sum((p * n for p, n in pools.values()), Resources())
    steady = standing + warm + task * slots
    dispatcher_extra = dispatcher_pod * surge
    generations = {name: p * n for name, (p, n, _) in deployments.items()}
    previous = analyze(previous_documents, namespace) if previous_documents is not None else None
    if previous and previous.pool_refs != pool_refs:
        raise ValueError("pool identities/template references changed; a dedicated pool migration model is required")
    old_generations = previous.generations if previous else generations
    rolling = dispatcher.get("strategy", {}).get("type") != "Recreate"
    old_dispatcher = old_generations["sandbox-dispatcher"] if rolling else Resources()
    # Claims name a live shared pool, not an immutable per-dispatcher template. Both
    # generations may obtain either template while the pool/controller converges.
    task_upper = task.maximum(previous.task if previous else task)
    old_slots = previous.slots if previous else slots
    old_tasks = task_upper * old_slots  # independent Claim/Pod GC outlives even Recreate
    previous_pools = previous.pools if previous else pools
    new_warm_upper = sum(
        (p.maximum(previous_pools.get(name, (p, 0))[0]) * n for name, (p, n) in pools.items()), Resources()
    )
    old_warm = sum((p.maximum(pools.get(name, (p, 0))[0]) * n for name, (p, n) in previous_pools.items()), Resources())
    transition_base = standing + new_warm_upper + task_upper * slots
    refresh = cron.maximum(previous.refresh if previous else cron)
    all_terminating = sum(
        (
            generation
            for name, generation in old_generations.items()
            if name not in deployments or required("Deployment", name).get("strategy", {}).get("type") != "Recreate"
        ),
        Resources(),
    )
    return Report(
        slots,
        warm.pods,
        quotas,
        {
            "steady": steady,
            "steady-refresh": steady + cron,
            # These two isolate infrastructure headroom at steady task concurrency.
            "dispatcher-refresh": steady + dispatcher_extra + cron,
            "refresh-overlap": steady + dispatcher_extra + cron * 2,
            "dispatcher-termination": transition_base + old_dispatcher + old_warm + refresh,
            "all-rollouts": transition_base + all_terminating + old_warm + refresh * 2,
            # One complete old generation may still own tasks while the new generation
            # accepts its full cap. maxSurge does not bound terminating Pods.
            "rollout-task-capacity": transition_base + old_dispatcher + old_tasks + old_warm + refresh,
            "unreclaimed-sandbox": steady + task * extra_sandboxes,
        },
        generations,
        task,
        pools,
        pool_refs,
        warm,
        cron,
    )


def _format(value: int, dimension: str) -> str:
    if dimension == "pods":
        return str(value)
    if dimension.endswith(".cpu"):
        return f"{value}m"
    for unit, divisor in (("Gi", 1024**3), ("Mi", 1024**2), ("Ki", 1024)):
        if value and value % divisor == 0:
            return f"{value // divisor}{unit}"
    return f"{value}B"


def main(argv=None, *, stdin: TextIO | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", nargs="?", default="-", help="rendered YAML file, or - for stdin")
    parser.add_argument("--namespace", default="ai-sandbox")
    parser.add_argument(
        "--previous-manifest", help="previous deployed final render; required to enforce generation scenarios"
    )
    parser.add_argument(
        "--require-scenario",
        choices=OPTIONAL_SCENARIOS,
        action="append",
        default=[],
        help="also fail on deficits in this diagnostic scenario (repeatable)",
    )
    parser.add_argument(
        "--extra-sandboxes",
        type=int,
        default=1,
        help="additional unreclaimed Sandbox Pods to diagnose, not a runtime bound",
    )
    args = parser.parse_args(argv)
    try:
        if GENERATION_SCENARIOS.intersection(args.require_scenario) and not args.previous_manifest:
            raise ValueError(
                "--previous-manifest is required for a generation gate; new input alone is same-spec diagnostic"
            )
        text = (stdin or sys.stdin).read() if args.manifest == "-" else Path(args.manifest).read_text()
        report = analyze(
            [doc for doc in yaml.safe_load_all(text) if doc is not None],
            args.namespace,
            args.extra_sandboxes,
            previous_documents=(
                [doc for doc in yaml.safe_load_all(Path(args.previous_manifest).read_text()) if doc is not None]
                if args.previous_manifest
                else None
            ),
        )
        if report.scenarios.keys() != SCENARIOS.keys():
            raise ValueError("quota scenario registry and computed scenarios differ")
    except (ValueError, KeyError, TypeError, AttributeError, StopIteration, OSError, yaml.YAMLError) as error:
        print(f"ERROR invalid quota input: {error}", file=sys.stderr)
        return 2
    print(f"namespace={args.namespace} steady-task-slots={report.slots} warm-pods={report.warm_pods}")
    print(f"generation-budget={'declared-previous-and-new' if args.previous_manifest else 'same-spec-diagnostic-only'}")
    failed = False
    for scenario, demand in report.scenarios.items():
        required = SCENARIOS[scenario] or scenario in args.require_scenario
        for name, hard in report.quotas.items():
            needs, limits = demand.budget(), hard.budget()
            pairs = [(dimension, needs[dimension], limits[dimension]) for dimension in DIMENSIONS]
            exceeds = any(need > limit for _, need, limit in pairs)
            failed |= required and exceeds
            status = ("FAIL" if required else "WARN") if exceeds else "PASS"
            print(f"{status} {scenario} quota={name} ({'required' if required else 'diagnostic'})")
            for dimension, need, limit in pairs:
                gap = (
                    f"deficit={_format(need - limit, dimension)}"
                    if need > limit
                    else f"remaining={_format(limit - need, dimension)}"
                )
                print(f"  {dimension}: demand={_format(need, dimension)} hard={_format(limit, dimension)} {gap}")
    print(
        "Static declared budget only: excludes live usage, unbounded terminating/GC backlog, admission mutation, "
        "and node capacity. Infrastructure-only surge scenarios hold task concurrency at steady; "
        "Generation gates require the previous final render; without it they assume identical old/new specs. "
        "rollout-task-capacity includes old tasks; all-rollouts isolates infrastructure overlap."
    )
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
