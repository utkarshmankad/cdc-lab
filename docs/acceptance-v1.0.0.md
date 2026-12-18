# `v1.0.0` acceptance checklist

The seven acceptance criteria of [specs.md §6](../specs.md), each with the evidence that proves it (plan.md M17.2). The pass/fail thresholds are those of [testing.md](../testing.md).

## Evidence

| Source | What ran |
|---|---|
| **Evidence run** [50246360508](https://github.com/utkarshmankad/cdc-lab/actions/runs/50246360508) | Manual run of the CI workflow on commit `b800bd7` of PR #27, on GitHub-hosted runners, 2026-12-18, with `experiment_rounds=3`. All 16 phases passed, then the five failure experiments three times in a row and the TLS smoke test. Later commits of PR #27 change only documentation and the start-up wait of two integration-test helpers. |
| **Clean clone on Colima**, 2026-12-18 | The README quickstart (§4, steps 1–5) on a new Colima VM (`--cpu 6 --memory 12 --disk 60`), first from a clone of `main` and then from a clone of `b800bd7`; the connector-outage experiment on the same stack, with the Grafana dashboard read afterwards. |
| **Milestone verification** | The runs and local checks recorded for M10–M16 in [plan.md](../plan.md) and [CHANGELOG.md](../CHANGELOG.md). |

## Criteria

### 1. 22 core containers start cleanly within the memory budget — proven

- Compose budget (Phase 3, `scripts/ci/compose-budget.sh`): 7,168 MiB for the 22 core services; 7,968 MiB for every service in every profile; 8,160 MiB with the TLS overlay. The ceiling is 8,192 MiB.
- Clean clone on Colima: `docker compose up -d --wait` started 22 healthy containers, and `minio-bootstrap` exited with code 0. `docker stats` showed 3,659 MiB in use at rest and at most 4,949 MiB during the connector outage.
- Evidence run, Phase 14: 22 healthy services, no restart or OOM kill, at most 3,953 MiB. Phase 15 under load: 23 services, no restart or OOM kill, at most 4,518 MiB.
- Found and fixed in M17: on a cold page cache `minio-bootstrap` was OOM-killed at 128 MiB, and then no later service started. Its limit is now 160 MiB ([architecture.md §8](../architecture.md), 2026-12-18).

### 2. Changes reach Bronze and Silver within the freshness targets — proven

- Steady-state p95 freshness below 10 s: evidence run, Phase 15, baseline p95 **4.465 s** on a GitHub runner; 2.837 s on Colima in M12 ([PR #20](https://github.com/utkarshmankad/cdc-lab/pull/20)). Consumer lag fell to 45 within 5.27 s of the end of the burst, and all 36,853 live rows and 3 deletions in Silver equalled the source.
- A single change on a fresh stack within 30 s: evidence run, Phase 14, all eight Bronze and Silver tables verified **7.70 s** after the source transaction committed; 8.96 s on the TLS stack in the same run.
- All four retail tables (`products`, `orders`, `order_items`, `price_changes`) are part of both checks.

### 3. Duplicates, replays, snapshots and poison pills leave Silver correct — proven

- Duplicates and replays: `SinkBronzeIT.landsEventsInBronzeIsolatesPoisonSkipsTombstonesAndReplaysAsDuplicates`, `SinkSilverIT.silverHoldsTheGuardedCurrentStateAndAReplayLeavesItUnchanged` and `BatchProcessorTest.aReplayIsCountedAsSkippedWithoutASilverCommitOrFreshnessSample` (Phases 6 and 7). In the evidence run the worker crash replayed 60 events in its first round; Silver skipped 57 of them as `skipped_duplicate_lsn`. After all 15 experiment runs, Silver equalled the source in a DuckDB comparison.
- Offset discipline: after every one of the 15 experiment runs, Bronze held every Kafka offset with 0 redelivered records, and lag returned to 0.
- Incremental snapshots never overwrite newer live writes: `SilverLsnGuardTest` and `IcebergSilverWriterTest` (Phase 6); `incremental-snapshot.sh` three times in the evidence run, with 16,282–36,999 snapshot reads while 1,377–2,809 orders were written live and rows were updated and deleted during the snapshot. Silver kept the latest live change of every row.
- Poison pills go to `cdc.dlq` without halting the partition: `SinkBronzeIT` (above), `BatchProcessorTest.aRecordFromAnUnmappedTopicGoesToTheDlq` and `aRowThatDoesNotFitTheSilverTableGoesToTheDlqAndReachesNeitherLayer`, `DlqRouterTest`, and the poison-pill cases of `EnvelopeParserTest` and `SchemaRegistrySchemaLookupTest`. Tombstones are counted, not routed: `TombstoneHandlingTest`.

### 4. The API enforces OAuth2, idempotency, pagination and the error envelope — proven

- `ControlPlaneContractIT` (Phase 7) runs the API against PostgreSQL 16, Kafka, Kafka Connect stubs and the mock OAuth2 issuer: `securedPage` (JWT and scopes), `idempotency` (`Idempotency-Key` per client, replay and conflict), `lifecycle`, `dlq` and `operations` (cursor pagination), and `webhook` (the documented `WebhookSecret` exception).
- `ScopeAuthorizationTest`, `IdempotencyServiceTest`, `CursorCodecTest`, `ErrorResponseSerializationTest`, `LogSanitizerTest` and `RequestLogBufferTest` (Phase 6) cover the rules one by one, including the bounded `logs` and the sanitized `logsDump`.
- Phase 8: the generated OpenAPI document matches `contracts/openapi.yaml`, including all 23 error codes, in the evidence run.

### 5. All 3 alerts fire under faults, resolve on recovery and show in Grafana — proven

- Evidence run, `connector-outage.sh` three times: `CdcConnectorDown` fired 72–80 s, `CdcWalRetentionHigh` 252–260 s and `CdcFreshnessP95Breach` 357–365 s after the connector was paused; all three resolved 329–349 s after it was resumed. The script also requires that the control plane stored the firing and the resolved state of each alert, which it receives through the Alertmanager webhook.
- Clean clone on Colima: the same experiment passed (82, 232 and 367 s; resolved 318 s after the resume). Grafana's dashboard **CDC Pipeline Overview & SLOs** then showed, for that window, each of the three alerts in its panel **Active Firing & Pending Alerts** going from inactive through pending and firing back to inactive, with the experiment marked on every time series. The same panel query, sent through Grafana's Prometheus data source, returned the pending and firing intervals of all three alerts.
- `promtool test rules infra/prometheus/tests/cdc.test.yml` (Phase 4) checks every rule's firing and recovery.

### 6. All 5 failure experiments run reproducibly and pass — proven

The evidence run executed each experiment three times in a row on GitHub-hosted runners, and every run passed its assertions:

| Experiment | Three runs |
|---|---|
| Connector outage | Alerts as in criterion 5; slot drained, no offset lost |
| Sink outage | 63 s outage, lag peak 3,904–3,966, caught up in 44–47 s, nothing lost |
| Worker crash (1 of 3 nodes) | Connect task moved to a surviving worker in 12–22 s; ZooKeeper leader election 0.4–1.6 s; Kafka controller failover 18.5–19.3 s; changes kept flowing |
| Schema evolution | New column visible in Silver after 4.7–7.7 s under load; 18 candidate schemas accepted and 10 rejected across all 7 compatibility modes |
| Incremental snapshot | Silver kept every newer live change, as in criterion 3 |

The nightly job runs all five every night on `main`. Earlier proofs: M13 [run 49477108587](https://github.com/utkarshmankad/cdc-lab/actions/runs/49477108587), M14 [run 49695295377](https://github.com/utkarshmankad/cdc-lab/actions/runs/49695295377), M15 [run 49743190825](https://github.com/utkarshmankad/cdc-lab/actions/runs/49743190825).

### 7. All 16 CI phases pass before merge — proven for the evidence commit

- The evidence run passed Phases 1 and 3–16 on `b800bd7`; Phase 2 (PR hygiene) runs only on pull requests.
- Branch protection on `main` requires Phase 16 (`CI gate`), which fails if any phase fails. PR #27 itself shows the result for its final commit.

## Before the tag

`v1.0.0` is tagged by the owner on `main` after PR #27 is merged ([branching.md §5](../branching.md)):

1. No open issue labelled `ci-nightly-failure`.
2. The latest scheduled nightly run on `main` passed. A failed nightly run opens a `ci-nightly-failure` issue, whichever job failed; a run that is still going has not opened one yet.
3. Tag the merge commit, for example `git tag -a v1.0.0 -m "cdc-lab v1.0.0" <merge-sha> && git push origin v1.0.0`, and publish [release-notes-v1.0.0.md](release-notes-v1.0.0.md) with it.
