# Pre-merge CI

## What this is

The pre-merge CI runs the OSDC validation battery against the `meta-staging-aws-ue1` cluster when PRs enter the merge queue. It is the gate that determines whether a PR is allowed to merge into `main`.

## Workflow shape

The workflow is defined in `.github/workflows/osdc-pre-merge.yml` and triggers on `merge_group` and `workflow_dispatch`. It is composed of five jobs:

1. `changes` — uses `dorny/paths-filter` to detect whether the PR touches osdc-related files. Outputs `osdc: true|false`.
2. `sandbox-maintenance` — protected human approval for the exact cluster, candidate SHA, workflow run and attempt. Reviewers must first pause all sandbox producers and collect results (see below).
3. `deploy-fast` — calls reusable `_osdc-deploy.yml` (lint+test → deploy `meta-staging-aws-ue1` → resume and verify its configured runner limits → smoke + integration tests). Runs only when osdc files changed.
4. `slow-tests` — calls reusable `_osdc-slow-tests.yml` (load-test → compactor + janitor → drain-test). Runs after `deploy-fast` succeeds. Informational only. Drain/undrain waits for both compactor and janitor, because it changes runner limits cluster-wide.
5. `pre-merge-ok` — marker job that always runs and reports SUCCESS when the gate is satisfied.

Dependency chain:

```text
changes → sandbox-maintenance → deploy-fast → slow-tests
   └───────────────┴───────────────┴─────→ pre-merge-ok
```

`pre-merge-ok` depends on `changes`, `sandbox-maintenance` and `deploy-fast`, but NOT on `slow-tests`.

## Sandbox maintenance approval (standalone PR A)

The sandbox currently configured on staging has local admission only. Ordinary full/base
updates must pause producers and drain before changing their dependencies. This workflow
does not automate pausing arbitrary external producers and does not claim lossless
full-load rolling updates or namespace-wide admission. It uses an explicit maintenance
review rather than setting an unconditional `OSDC_SANDBOX_SUBMITTERS_PAUSED=yes`.

A repository administrator must configure the **`osdc-sandbox-maintenance` GitHub
environment with required human reviewers**, enable prevention of self-review as
appropriate, and restrict deployments to trusted merge-queue/manual candidate refs.
This repository change does not configure those remote settings. Without a matching
server-side approval, including when GitHub auto-creates an unprotected environment,
the verification job fails closed and deployment does not start.

For each queued candidate:

1. While `sandbox-maintenance` waits, coordinate the maintenance window. Pause **all**
   sandbox producers externally. Collect all asynchronous results and let synchronous
   calls finish receiving their complete responses and files. Keep caller runners,
   proxies, controller and storage alive. Hold that pause through deploy and validation.
   Do not queue another `osdc-staging` workflow to perform this work: this run already
   holds that concurrency group. If the pause cannot be established, reject the review.
2. For the first upgrade, legacy dispatcher Pods do not gain the new shutdown protocol.
   After requests and responses have finished and results have been collected, use the
   separately authorized manual maintenance procedure to remove those legacy Pods.
   Confirm no live or terminating legacy Pods remain. The gate deliberately still
   rejects them; this approval is not permission to kill an in-flight legacy task.
3. Approve the **`osdc-sandbox-maintenance`** environment deployment with exactly this
   comment, substituting the current run's full SHA, numeric run ID and run attempt
   shown by GitHub (use Re-run all jobs or a new workflow run to obtain a new receipt; Re-run failed jobs does not rerun a successful approval job):

   ```text
   sandbox-paused-and-collected cluster=meta-staging-aws-ue1 sha=<40-character-SHA> run=<run-id> attempt=<run-attempt>
   ```

4. The approval job and reusable deploy job both verify the current run metadata and
   [GitHub review history](https://docs.github.com/en/rest/actions/workflow-runs#get-the-review-history-for-a-workflow-run).
   Missing reviews, rejected receipts, bots, wrong environments and stale SHA/run/attempt
   receipts cannot emit `paused=yes`. The reusable job checks the provided receipt before obtaining AWS
   credentials. This is a process gate, not IAM privilege separation: OIDC is job-wide
   and inventory/deployment use the same role. It then checks live state after making read-only calls with the deployment role:
   a candidate configuration without the module is not proof of uninstallation.
   A live sandbox namespace/resources still require approval; unreadable inventory
   or a missing consumer drain gate stops deployment. Only a verified empty target
   with no configured sandbox needs no receipt.
5. `just deploy` selects a private target kubeconfig, verifies its EKS endpoint and CA,
   checks actual old Pods, scales supported dispatchers to zero, and waits for Pods,
   Claims and Sandboxes before base changes. Failed checks/deployment keep producers
   paused; repair and revalidate before resuming. Resume all producers only after
   deployment, caller dependencies, smoke and integration validation succeed.

Reusable callers that add `agent-sandbox` must provide this protected review step and
pass `sandbox_maintenance_environment: osdc-sandbox-maintenance`; setting that string
alone does not authorize anything. Production configurations currently omit sandbox.
No real staging run or environment-settings change is evidenced by local mocked tests.
The pinned-client multi-minute task/file delivery rehearsal remains a separate pending
acceptance; see the sandbox README. Allow for human approval and drain time as well
as the CI battery when configuring the merge-queue timeout below.

## Deployment transaction and supported maintenance ownership

A deployment freezes `clusters.yaml`, its logical ID and backend region for all nested
recipes. Existing S3 base state must identify the same physical EKS ARN/endpoint;
STS account, live ARN, CA and creation identity are checked and pinned. Ordinary
maintenance rejects adoption, implicit rename/migration and EKS replacement plans.
A genuinely new state/cluster requires an independently verified
`OSDC_EXPECTED_EKS_ARN`; it is not inferred as an adoption exemption.

Every plan uses an absolute private path and `TF_DATA_DIR`, with a saved-plan hash
and physical target ARN checked before apply. Full deployment prepares available
module plans and offline checks before base's final confirmation and first scale-down;
dispatcher is restored last. If an existing base plan changes outputs consumed by
preplanned downstream modules, full stops before draining: first review and execute
base-only maintenance, keep producers paused, then run a newly planned full/module
update against the new base outputs. Compiled old-base plans are not reused across
that transition. A first-install module plan that needs new base state is
prepared after base exists, when no old sandbox work can be disrupted. Failed
preflight/planning or declined final confirmation does not stop an existing dispatcher.
After confirmation, later failures keep producers paused; there is no automatic rollback.

**One maintainer per physical target, through validation, is a required precondition.**
A local target lock rejects overlapping sessions on one host; it is not a distributed
lock and cannot exclude another host or raw administrator commands. Supported CI callers
must hold their workflow concurrency group through deploy, smoke and integration, as
pre-merge and production callers do. A manual maintainer must coordinate with CI and
other hosts until validation and explicit producer resumption finish. Do not bypass a
lock; after an unclean kill verify no owner remains before recovering an orphan.

The deploy job is capped at 110 minutes, below its 120-minute role session (lint/test
also consume job time). Normal maintenance waits up to 45 minutes for actual controllers
and resources, then uses a 10-minute dispatcher startup watch from zero replicas.
It does not add credential renewal or promise an unlimited deployment window. Timeout
is a failed maintenance, not authorization to resume producers.

## Fast vs slow jobs

| Aspect            | Fast (`deploy-fast`)                       | Slow (`slow-tests`)                  |
|-------------------|--------------------------------------------|--------------------------------------|
| What it runs      | lint + test, deploy meta-staging-aws-ue1, resume + verify runner limits, smoke, integration | load-test, compactor e2e, janitor e2e, drain/undrain |
| Gates merge?      | Yes (via `pre-merge-ok`)                   | No (informational only)              |
| Typical duration  | ~30-60 min                                 | ~2.5-4 h (estimate; pending live validation) |
| Failure effect    | Blocks merge                               | Surfaces red check, merge still allowed |

## The marker job

`pre-merge-ok` is the SOLE required check on the merge queue. It always runs (no path filter) and reports SUCCESS when either:

- the path filter excluded the PR (no osdc changes), or
- `sandbox-maintenance` and `deploy-fast` both succeeded.

It is independent of `slow-tests` — slow failures do not flip the marker red.

Without this marker, the merge queue cannot distinguish "fast green, slow still running" from "all checks done". Required-status configuration would either wait forever on slow-tests or wait forever on a skipped job.

## Atomicity guarantee

The workflow declares a workflow-level concurrency group:

```yaml
concurrency:
  group: osdc-staging
  cancel-in-progress: false
```

The lock is held for the ENTIRE workflow run — fast AND slow. No other workflow that joins the `osdc-staging` group can touch staging mid-battery.

Trade-off: PR2's `deploy-fast` will not START until PR1's `slow-tests` finish. Queue throughput is bounded by the slow path.

## Required GitHub Settings configuration

This is the section operators MUST read.

### Required status checks

Repo Settings → Rules → "main" ruleset → Merge queue → Required status checks. The list MUST contain ONLY:

- `pre-merge-ok`

It MUST NOT contain individual job names like `Deploy meta-staging-aws-ue1`, `Smoke tests`, `Integration tests`, `Load tests`, `Compactor e2e tests`, `Janitor e2e tests`.

Why: those individual jobs may be SKIPPED (path filter excluded the PR) and never report. The merge queue would wait forever for a check that never arrives. The `pre-merge-ok` marker always runs and always reports.

### Status check timeout

Repo Settings → Rules → "main" ruleset → Merge queue → Status check timeout. MUST be raised from the currently configured 60 minutes to 360 minutes (6 hours).

Why: the concurrency group `osdc-staging` is held for the entire battery, including drain-test. When PR2 enters the queue while PR1's slow-tests are still running, PR2's `deploy-fast` cannot start. PR2's required check `pre-merge-ok` stays pending. With the currently configured 60-minute timeout, GitHub can eject PR2 before it gets a chance to run. Raising the timeout provides more headroom, but does not guarantee coverage of worst-case queueing and execution time.

### Build concurrency

Repo Settings → Rules → "main" ruleset → Merge queue → Build concurrency. Can stay at default. The workflow-level concurrency group serializes regardless.

## What to do when slow-tests fail

Slow-test failures DO NOT block merges (by design). They surface as a red check in the PR's Actions tab but the PR can still merge. Treat slow-test failures as a regression report for someone to investigate post-merge.

- If load-test fails: check that the canary GitHub token still works and that the runner controller is healthy in `meta-staging-aws-ue1`.
- If compactor fails: investigate node-compactor pod logs in `meta-staging-aws-ue1`.
- If janitor fails: investigate image-cache-janitor in `meta-staging-aws-ue1`.
- If drain/undrain fails: check the controller's canary PR/run URL, live `maxRunners`, listener `gha_capacity_advertised_max_runners`, and the recovery step. Missing listener metrics are failures, not evidence of zero capacity. If recovery failed, run `just resume-runners meta-staging-aws-ue1` from `osdc/` with staging AWS access and explicit `OSDC_UNTAINT_NODES=no`. This restores configured limits while preserving refresh taints. The recipe still defaults to `OSDC_UNTAINT_NODES=yes`; omit the override only when you explicitly intend to allow old nodes to accept new pods. Verify live runner limits and refresh taints afterward.

The drain-test job holds `osdc-tofu-<cluster>` through its recovery step (up to the 120-minute job timeout). Manual `osdc-drain.yml` and `osdc-undrain.yml` jobs share this lock and will queue behind it. For urgent manual intervention, cancel the active drain-test job first, wait for its recovery step and drain writers to stop, and inspect live limits and taints before starting the manual operation.

No notification automation today — see follow-up section.

## Path filter

The `changes` job uses `dorny/paths-filter` against these patterns:

- `osdc/**` (excluding test files under `tests/` and `*_test.py` / `test_*.py`)
- `.github/workflows/osdc-pre-merge.yml`
- `.github/workflows/osdc-deploy-prod.yml`
- `.github/workflows/_osdc-deploy.yml`
- `.github/workflows/_osdc-slow-tests.yml`

When none of these change, `deploy-fast` and `slow-tests` are skipped. `pre-merge-ok` reports success trivially.

## Manual re-run

To force a re-run of the full battery without a PR: dispatch `osdc-pre-merge.yml` via the Actions UI. `workflow_dispatch` forces `osdc: true` regardless of file changes, so both fast and slow run.

### Drain/undrain test

The CI drain/undrain test runs only on `meta-staging-aws-ue1`, after load-test, compactor, and janitor complete. It verifies that runner limits can be drained to zero and then restored, using a temporary canary PR in `pytorch/pytorch-canary`. Local real execution is rejected; the controller requires `OSDC_DRAIN_TEST_LIVE=true`, which `_osdc-slow-tests.yml` sets only in the CI drain-test step. To run the real test manually, dispatch `osdc-pre-merge.yml` from the desired branch.

For implementation details, offline checks, and live acceptance steps, see [`osdc/integration-tests/drain-test/README.md`](../integration-tests/drain-test/README.md).

## Known trade-offs (already accepted)

- Queue throughput drops under sustained load — direct cost of the atomicity guarantee.
- Slow-test failures produce no automated notification today. Future work could add a Slack ping or auto-issue on slow failure.
- The required-checks configuration lives in repo Settings, not in YAML. New repo admins must read this doc to set it up correctly.

## Files involved

| File | Role |
|------|------|
| `.github/workflows/osdc-pre-merge.yml` | Entry point, orchestrates fast + slow + marker job |
| `.github/workflows/_osdc-deploy.yml` | Reusable: deploy (+ staging runner resume/verify) + smoke + integration |
| `.github/workflows/_osdc-slow-tests.yml` | Reusable: load-test + compactor + janitor + drain-test |
| `osdc/integration-tests/drain-test/` | Offline assertions/tests, real canary probe template and drain/undrain controller |
