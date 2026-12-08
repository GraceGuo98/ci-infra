"""Complete single-pool render and the matching immutable runtime budget."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dispatcher"))

import yaml
from sandbox_budget import difference
from validate_quota import analyze


def render(documents):
    report = analyze(documents)
    if report.warm_pods:
        raise ValueError("runtime reservation currently requires the zero-warm cold pool topology")
    budget = {
        "slots": report.slots,
        "task": report.task.budget(),
        "infrastructure": difference(report.scenarios["steady-refresh"], report.task * report.slots).budget(),
    }
    documents = [
        d for d in documents if not (d["kind"] == "ConfigMap" and d["metadata"]["name"] == "dispatcher-budget")
    ]
    documents.append(
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "dispatcher-budget",
                "namespace": "ai-sandbox",
                "labels": {"osdc.io/module": "agent-sandbox"},
            },
            "data": {"budget.json": json.dumps(budget, sort_keys=True)},
        }
    )
    return documents


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        documents = render([d for d in yaml.safe_load_all(sys.stdin) if d])
    except (ValueError, KeyError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    yaml.safe_dump_all(documents, sys.stdout, sort_keys=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
