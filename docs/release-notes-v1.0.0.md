# `cdc-lab` v1.0.0 release notes

`v1.0.0` is the first release of `cdc-lab`: a local, high-availability change data capture lab that streams a PostgreSQL 16 retail database through Debezium and Kafka into Apache Iceberg tables, inside an 8 GiB memory budget on a Mac. It is a proof of concept for learning and experiments, not a production system ([security.md](../security.md)).

The seven acceptance criteria of [specs.md §6](../specs.md) and the CI runs and experiments that prove them are listed in [acceptance-v1.0.0.md](acceptance-v1.0.0.md). Every change and its verification is in [CHANGELOG.md](../CHANGELOG.md).

## What it contains

| Area | Milestones | What you get |
|---|---|---|
| Streaming | M02, M03 | 3 ZooKeeper nodes, 3 Kafka brokers (`RF=3`, `min.insync.replicas=2`, no unclean leader election) and 3 Kafka Connect workers with the Debezium PostgreSQL connector and Avro through Schema Registry. |
| Lakehouse | M04–M06 | MinIO with least-privilege accounts, an Iceberg REST catalog, and `cdc-sink`: raw changes appended to `retail_bronze`, deduplicated state in `retail_silver` with the LSN guard, soft deletes, a dead-letter topic `cdc.dlq` and offsets committed only after Iceberg commits. |
| Control plane | M07–M09 | A Spring Boot 4 API with OAuth2 scopes, `Idempotency-Key`, cursor pagination and one error envelope: register, pause, resume and delete sources, incremental snapshots, schema compatibility checks, DLQ inspection, experiment records and the Alertmanager webhook. |
| Observability | M10 | Prometheus with the 3 mandatory alerts and 2 early warnings, Alertmanager, 3 Grafana dashboards and a read-only Kafka UI on demand. |
| Verification | M11–M15 | The Phase 14 smoke test, a traffic generator with the flash-sale performance test (Phase 15) and the 5 failure experiments, which run every night. |
| Hardening | M16 | A TLS 1.3 overlay with SCRAM accounts and Kafka ACLs, and its nightly smoke test. |
| Release | M17 | The README quickstart, verified from a clean clone; the acceptance checklist; the `minio-bootstrap` memory fix below. |

## Requirements

- macOS with 24 GB of memory and Colima: `colima start --cpu 6 --memory 12 --disk 60`. The clone must be below your home folder.
- Java 21, Python 3.10+, `curl` and `jq`. Maven comes with the repository.
- Container limits: 7,168 MiB for the 22 core services, 7,968 MiB with every profile and the one-shot `minio-bootstrap`, 8,160 MiB with the TLS overlay. The ceiling is 8,192 MiB.

Start with [README §4](../README.md#4-local-setup-guide-macos--colima).

## Upgrading a local stack

- **`minio-bootstrap` now has 160 MiB instead of 128 MiB.** On a cold page cache the old limit could kill it during `mc admin policy attach` (exit 137), and then no service after it started. `docker compose up -d --wait` applies the new limit. If a stack is stuck with `minio-bootstrap` exited 137, run the same command again.
- Stacks created before M06 (PR #13) must be recreated with `docker compose --profile '*' down -v`, because the Silver tables changed.
- Remove the default stack with its volumes before you start the TLS overlay ([README](../README.md#run-the-stack-with-tls)).

## Known limits

- **A proof of concept.** The Production Hardening Baseline of [security.md](../security.md) lists what production would need: secrets management, TLS and authentication for every endpoint, backups and more.
- **Plain HTTP stays** on the Control-Plane API, the mock OAuth2 issuer, the metrics endpoints and the web interfaces, also on the TLS stack. All of them are published on `127.0.0.1` only.
- **On the TLS stack**, MinIO still accepts TLS 1.2, and any service with a certificate of the service CA can register schemas in Schema Registry. The five failure experiments run nightly on the default stack, not on the TLS stack.
- **Third-party images:** Phase 12 scans only the project's own images. On 2026-12-12 the newest pinned patches of Prometheus, Alertmanager, Grafana, kafka-exporter and Kafbat UI had fixable HIGH findings, and Kafbat UI 1.5.1 (profile `ui`) two CRITICAL ones in Spring WebFlux, CVE-2026-47890 and CVE-2026-47892 ([docs/m10-observability.md](m10-observability.md)). The UI is off by default, read-only, behind a login and on loopback; leave it off when you do not need it.
- **Expiring exceptions:** the license exceptions for Logback and Jakarta Annotation expire on 2027-03-11, and the Jakarta Servlet exception and the Guava CVE-2026-102554 suppression on 2027-03-12. After these dates the exceptions no longer apply, and the dependency and image scans (Phases 11 and 12) fail until they are reviewed.
- **Release blocker gap:** a nightly run that fails before the experiment or TLS jobs opens no `ci-nightly-failure` issue. Check that the latest nightly run on `main` passed before you tag.
- **Memory headroom:** 32 MiB remain below the 8,192 MiB ceiling with every profile and the TLS overlay. A new service needs memory taken from an existing one.
