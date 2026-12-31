# Testing

Four tiers (unit, integration, live and e2e), each catching a different class
of bug, plus two suites that check what ships with the chart.

## Unit (`go test ./...`, always runs)

Every `internal/resources/*` package tests against its own hand-written
fake AWS client, and `internal/controller` runs the same reconciler code
against a real Kubernetes API server via envtest (real CRDs, finalizers,
watches) with those same fakes standing in for AWS.

The controller package also runs a live manager (with the production
cache configuration from `ManagedObjectCache`) through failure and hostile
state rather than the happy path: one section failing while the others
carry on and recover by themselves, no hot loop on a persistent error, a
deletion that can't finish yet, a ConfigMap or Secret the operator didn't
create sitting at its name, a user-owned ServiceAccount, the credentials
Secret and ConfigMap being deleted, corrupted, relabelled or losing their
owner reference, and cross-namespace sharing being revoked. The CRD's
admission rules (patterns, bounds, CEL immutability) are checked against
the real API server with a table of invalid specs.

The common lifecycle (create, adopt, foreign-resource refusal, retain and
relinquish, delete safety, pending-deletion cancellation) is defined once in
`internal/resources/lifecycletest` and run by each resource package through
its own `TestSharedLifecycleScenarios`, so their coverage of it can't drift
apart.

Two further suites run with the unit tier. `test/policy` renders the chart's
admission policies and the shipped samples and applies them to a real API
server (envtest), so it needs `helm` and skips without it. `test/alerts` runs
the Prometheus alert rules through `promtool` in CI.

**What this can't catch:** a fake only ever encodes our own belief about
how an AWS API behaves. If that belief is wrong — a misread error code, a
field we assumed was optional but isn't — a fully green unit suite will
never notice, because the fake just does whatever we told it to.

## Integration (`make test-integration`, CI-gated on every push)

Runs the real AWS SDK against a [LocalStack](https://www.localstack.io/)
container instead of the fakes, for the create/adopt/drift-correct/delete
lifecycle of each resource type. This is what actually catches the gap
above: it validates real request/response shapes and real error codes,
not our mental model of them.

Gated behind the `integration` build tag, so a bare `go test ./...` never
touches Docker or a network dependency — local iteration stays exactly as
fast and dependency-free as it is today. Run it locally with:

```sh
make test-integration
```

which starts LocalStack, runs the suite, and tears the container down
afterward. CI runs the same suite unconditionally on every push, via a
LocalStack service container — see `.github/workflows/test.yml`.

**Current coverage:** SQS, S3, SNS, DynamoDB, and IAM — each covering the
same baseline lifecycle (create+tags, idempotent reconcile, adopt/refuse
an unowned resource, forced delete), plus SQS's subscription management
(real SNS `Subscribe`/`Unsubscribe` and the queue policy grant together).
S3 in particular also has code guessing at string-matched error codes
with no typed SDK exception to verify against
(`isServerSideEncryptionConfigurationNotFound`, `isNoSuchTagSet`). Two things
are deliberately deferred here
— LocalStack's community edition is the least faithful of the services
this project depends on for both, so testing against it risks false
confidence more than real coverage:

- Standalone KMS (the `kms.resources` type, as opposed to the
  dedicated-key path every other resource type already exercises).
- CloudWatch alarms — confirmed directly, not just assumed:
  `DescribeAlarms` against the pinned LocalStack image returns a
  persistent `500 InternalError` ("An unknown error occurred when trying
  to serialize the response") — LocalStack's own CloudWatch alarm
  emulation, not a bug in this project. No integration tier for alarms as
  a result; it still has a live tier (below), which passes against real
  AWS.

New integration-tested packages get a `<package>_integration_test.go`
file with a `//go:build integration` tag, added to
`INTEGRATION_TEST_PACKAGES` in the `Makefile` and to the `go test` command
in `.github/workflows/test.yml`.

## AWS Emulator (`make test-emulator`, CI-gated on every push)

Runs the live tests of every service but SNS, RDS's included, and the SQS,
S3, DynamoDB and IAM integration tests against
[AWS Emulator](https://github.com/aws/aws-emulator). Needs only Docker: Go
runs in a container. The RDS test builds its own VPC and DB subnet group
there. A pass here doesn't replace the live run: the emulator has its own
gaps, and the tests that need AWS itself skip.

- **Pinned and verified.** The package version and its SHA-256 are in the
  `Makefile`; the image build fails unless the package is signed by the key
  whose fingerprint AWS publishes. To upgrade, change `EMULATOR_VERSION` and
  both checksums together.
- **No network.** The emulator runs with `--network none` and the tests share
  its network namespace, so no request can reach AWS. Tests that need AWS
  itself (policy validation, plain-HTTP refusals, permission checks with a
  narrowed role) skip when an endpoint is set.
- **Telemetry off**, and signature checks off so the tests' fixed test
  credentials work.
- **SNS is excluded** until
  [aws/aws-emulator#459](https://github.com/aws/aws-emulator/issues/459) and
  [#858](https://github.com/aws/aws-emulator/issues/858) are fixed: it applies
  `aws:SecureTransport` deny statements to HTTPS requests, and SNS delivers to
  SQS without that key, so every queue's deny drops the delivery.
  e2e stays on LocalStack, since the emulator's certificate covers only
  `localhost` ([#23](https://github.com/aws/aws-emulator/issues/23)).

## Live (`make test-live`, never runs in CI)

The same idea as the integration tier, one level up: real AWS instead of
LocalStack, the final check that LocalStack's own emulation hasn't itself
diverged from real AWS behavior. Deliberately **never** runs in GitHub
Actions CI — it would need real AWS credentials in a public repo's CI
secrets, costs money per run, and can't be bounded to "only ever talks to
LocalStack" the way the integration tier can. Gated behind the `live` build
tag, so it's never picked up by `go test ./...`, `make test-integration`, or
CI by accident. Every test skips cleanly (via a harmless
`sts:GetCallerIdentity` check) unless real credentials resolve through the
standard AWS credential chain, creates its own uniquely-named real
resource(s), and cleans up via `t.Cleanup` even on failure.

**Current coverage:** SQS (including subscriptions), SNS, S3, DynamoDB,
IAM, KMS, alarms (CloudWatch), and RDS. Each tier is deliberately
lean — a handful of tests per service, not exhaustive scenario coverage —
and targets specifically the kind of thing a fake or LocalStack can't be
trusted to catch: real, undocumented, or easy-to-mismodel API behavior
(wrong exception types, string-matched error codes with no typed SDK
equivalent, illegal characters in a generated name, a transient state
missing from the shared retryable-error classification), not plain CRUD.
Findings from this tier that turned out to be real bugs get fixed directly
in the relevant package, not logged here — `git log` and
[aws-assumptions.md](aws-assumptions.md) are the record of what's actually
been confirmed against real AWS and when.

Each service also takes one resource through `lifecycletest.RunReal`: default
tags, the claim for a cluster, the handover to another, and a pass that must
write nothing. It sets the process's cluster, so fetch the shared KMS key
before calling it. Alarms, which are claimed only when they change, have their
own version.

The dedicated-key path (every other type's `encryption.enabled`) is exercised
end to end through the sqs, sns, s3 and dynamodb live tests, including its
delete path, which schedules deletion directly with a real
`ScheduleKeyDeletion` at AWS's 7-day minimum because AWS has no faster way to
delete a key. The standalone `kms.resources` type has its own live tests for
creation, tagging, rotation and adoption, cleaned up the same way. They
deliberately don't re-verify `kms.Cleanup()`'s `ScheduleKeyDeletion` call: its
shape is already proven by the dedicated-key tests, and the rest of
`Cleanup()` is pure Go covered by the unit tier.

RDS is live-only: LocalStack's community edition doesn't implement it, so
there is no integration or e2e tier for it. Its long test creates one
real `db.t4g.micro` instance and walks the whole lifecycle (ownership tags,
credentials delivery, drift correction, ingress grant and revoke, adoption,
cluster handover, the storage alarm's metric, credential rotation, the
final-snapshot safety net, storage growth), taking
about 16 minutes including teardown and costing a few cents. `make
test-live` allows 45 minutes for the package. It needs a
pre-existing DB subnet group (`RDS_LIVE_TEST_SUBNET_GROUP`) and optionally an
existing enabled KMS key (`RDS_LIVE_TEST_KMS_KEY_ARN`, never modified by the
test); against AWS it skips if the subnet group isn't set.

Some live tests need more than the operator's own permissions. The policy
checks call `access-analyzer:ValidatePolicy` (free, skipped when denied), and
the tests that find out whether an action in the permissions table is really
needed create a temporary role with `iam:CreateRole`, `iam:PutRolePolicy` and
`sts:AssumeRole`, and delete it afterwards.

Run it locally with whatever already authenticates your AWS CLI:

```sh
make test-live
```

## E2E

`make test-e2e` (`test/e2e/`, tagged `e2e`): spins up a kind cluster,
deploys the built manager image, and deploys LocalStack inside the
cluster itself (`localstack-system` namespace, kept separate from the
manager's own namespace since LocalStack's image doesn't run under the
manager's restricted Pod Security Standard). Beyond the baseline check
that the manager comes up healthy and serves metrics, a dedicated
lifecycle suite per resource type (SQS, SNS, S3, DynamoDB, KMS) applies a
real `AppDependencies` CR and verifies the full lifecycle end-to-end
against that in-cluster LocalStack: create, adopt an untagged resource,
retain-and-relinquish on removal from spec, the non-empty delete guard,
and pending-deletion cancellation when a resource reappears in spec.
Distinct from the integration tier above specifically in scope, not
mechanism — both go through LocalStack, but this tier drives everything
through a real Kubernetes reconcile loop (CRDs, finalizers, the actual
controller binary) rather than calling package functions directly. The SQS
lifecycle also runs the `kubectl appdeps` CLI (built with `make cli-build`)
against the live CR, checking `status`, `resources -o json`, `retained` and
`version`.

A second suite, `resilience_test.go`, checks what only a real cluster and
manager can show and does not depend on AWS being faithful: the manager's
actual RBAC (what it can and cannot do), admission rejections and
immutable fields at a real API server, an unauthorized RDS subnet group
becoming authorized when a grant appears, garbage collection of owned
objects when a CR is deleted while the retained queue is left behind with
ownership released, a burst of CRs (no duplicates, no leaks, no OOM kills),
a ServiceAccount the user owns having the role merged in and released again
without being deleted (the garbage collector runs here), a queue shared across
namespaces being withheld until the owner grants it, granted with the policy
visible in AWS, and taken away again on revoke, the leader's reconcile
metrics, leader failover after the leader is killed, a full manager restart that
must not recreate or forget anything, an AWS outage (in-cluster objects are
never deleted, a deletion is held, and everything recovers by itself once
AWS returns with its state wiped), and a manager started with no reachable
AWS, which must stay up but unready rather than crash-loop.

## Release smoke test

`smoke-release.yml` runs inside the release workflow, after the image and
chart are pushed and before `:latest` is moved or the GitHub Release is
created. On a fresh kind cluster with an in-cluster LocalStack it installs
what was actually published, the way the README tells users to: the OCI
chart (pulled anonymously, no image override, so the chart's default tag has
to resolve to the published image), checking both CRDs establish and both
manager replicas become ready, then a real `AppDependencies` CR reaching
`Ready` and being deleted again; then the same with the `install.yaml`
bundle built the way the release builds it. The e2e suite never touches
either path, since it deploys a locally built image through kustomize.

The `kubectl appdeps` archives are checked separately. Every PR builds them
with `make cli-release` and runs `hack/verify-cli-release.sh` over the result
(the `cli-release` job: contents, checksums, version, a static build). In the
release workflow they are also signed and given an SBOM, and a `smoke-cli` job
downloads them and runs `cosign verify-blob` on each before the release is
created.

A failure leaves an unreferenced tag in the registry rather than a broken
release people have already pulled; fix forward with the next patch. It can
also be run by hand against any published version (Actions, Release Smoke
Test, Run workflow).

## Load run

`load-run.yml`, run by hand only (Actions, Load Run, Run workflow), measures
memory and CPU in kind against LocalStack with 100 to 1,000 CRs, unrelated
ServiceAccounts, Secrets and ConfigMaps, and 5, 20 and 50 workers. Each
scenario uploads `summary.tsv`, samples every 5 seconds and a heap profile per
step. `hack/load/run.sh` does the work; it never touches a real cluster or AWS.
The CRs use SQS, DynamoDB and dedicated KMS keys only: LocalStack can't create
an SNS topic or a tagged S3 bucket the way the operator does (see E2E), and
doesn't emulate alarms, standalone keys or RDS faithfully.

