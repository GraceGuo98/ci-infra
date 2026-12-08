"""Refuse an ordinary rollout over live Pods lacking the drain protocol.

Read-only deployment guard, not an admission controller or proof of live drainage.
Legacy Pods must be quiesced and removed by coordinated maintenance before upgrade.
"""

import json
import sys


def legacy_pods(document: dict) -> list[str]:
    legacy = []
    for pod in document["items"]:
        if pod.get("status", {}).get("phase") in {"Succeeded", "Failed"}:
            continue
        spec = pod["spec"]
        container = next((c for c in spec["containers"] if c["name"] == "dispatcher"), {})
        env = {entry["name"]: entry.get("value") for entry in container.get("env", [])}
        try:
            timeout, settle = int(env["DRAIN_TIMEOUT_SECONDS"]), int(env["DRAIN_SETTLE_SECONDS"])
        except (KeyError, TypeError, ValueError):
            timeout, settle = 0, 0
        compatible = (
            container.get("readinessProbe", {}).get("httpGet", {}).get("path") == "/readyz"
            and container.get("lifecycle", {}).get("preStop", {}).get("exec", {}).get("command")
            == ["/bin/sh", "-c", f"kill -TERM 1; sleep {settle}"]
            and 0 <= settle < timeout < spec.get("terminationGracePeriodSeconds", 0)
        )
        if not compatible:
            legacy.append(pod["metadata"]["name"])
    return legacy


def main() -> int:
    try:
        legacy = legacy_pods(json.load(sys.stdin))
    except (KeyError, TypeError, ValueError):
        print("ERROR: cannot validate live dispatcher drain protocol", file=sys.stderr)
        return 2
    if legacy:
        print(
            "ERROR: live dispatcher Pods lack the drain protocol: "
            + ", ".join(legacy)
            + ". Pause submitters, finish requests/collect results, scale to zero and wait for actual Pod removal before upgrading.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
