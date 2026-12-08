"""Exact resource arithmetic shared by static checks and live admission."""

from __future__ import annotations

import re
from dataclasses import astuple, dataclass
from decimal import Decimal, localcontext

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


def from_budget(value: dict) -> Resources:
    if set(value) != set(DIMENSIONS):
        raise ValueError("all seven budget dimensions are required")
    return Resources(**{DIMENSION_FIELDS[k]: _count(v, k) for k, v in value.items()})


def difference(left: Resources, right: Resources) -> Resources:
    return Resources(*(max(0, a - b) for a, b in zip(astuple(left), astuple(right), strict=True)))
