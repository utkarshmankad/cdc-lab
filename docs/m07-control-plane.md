# M07 control-plane foundation

## Run locally

Use Java 21, Docker and a private .env based on .env.example. Replace the sample passwords and set CDC_CURSOR_KEY to a base64-encoded random 32-byte key. Keep the same key across restarts to preserve cursors. Use the role initialization instructions in architecture.md for a pre-M07 database. The mock issuer accepts synthetic clients for local testing only.

```sh
./mvnw -pl :control-plane-api -am package
docker compose up -d --build --wait control-plane-api
curl -fsS http://127.0.0.1:8080/actuator/health
curl -fsS -H 'Host: oauth2-server:8085' \
  -d 'grant_type=client_credentials&client_id=cdc-reader&client_secret=example' \
  http://127.0.0.1:8085/default/token |
  jq -er '"Authorization: Bearer " + .access_token' |
  curl -fsS -H @- http://127.0.0.1:8080/api/v1/sources
```

The Host header makes the issuer match the Compose service name. A new database returns an empty items array, limit 20, null nextCursor and hasMore false. Mutations arrive in M08. Callers must pass the verified JWT client_id to IdempotencyService and let the claim commit before dispatch. If dispatch throws, the claim remains in progress until expiry to prevent a duplicate action with an unknown outcome.

## Verification on 2026-12-12

Full clean Maven verification under the integration profile passed, including PostgreSQL 16, Flyway, live JWKS authentication and HTTP error envelopes. The database tests cover client isolation, replay, concurrent claims, payload conflicts and expiry. The coverage-gate profile measured 229/249 lines and 89/103 branches in the API module. The contracts profile and scripts/ci/openapi-parity.sh matched the generated spec and all 22 error codes. The committed JSON representation is valid YAML 1.2. The Compose request above returned the expected empty page. All 106 Bats checks, ShellCheck on new scripts, actionlint, workflow guard and the SQL baseline check passed.

## Tentative RCA summary

The failures below occurred during local verification. Connect, replication slots, consumer lag and DLQ were outside these checks. Confidence is high for each diagnosis because the same checks passed after the targeted remediation.

| Incident and symptom | Evidence and likely cause | Safe remediation and verification |
| --- | --- | --- |
| Docker unavailable | The default Colima socket was unavailable and SSH was refused. | Run in an isolated profile with a dedicated socket. Testcontainers and Compose both passed. |
| Test classes unavailable | Failsafe tried to load application classes from the repackaged Boot archive under BOOT-INF. | Use the compiled classes directory. All three API integration tests ran. |
| Compilation and static analysis | A raw schema type failed strict compilation. Security and mutability findings included endpoint inventory and correlation header access. | Parameterize the schema, retain CSRF protections, use constant-time comparisons and immutable serialization state. Document only the two method-specific findings in spotbugs-exclude.xml. Maven verification passed. |
| Contract comparison unavailable | Colima could not mount the host temporary directory. | Stage the checksummed tool under the ignored module target directory. The comparison returned no differences. |
| Workflow tests lacked YAML support | Isolated Python could not import PyYAML. | Install the hash-pinned CI requirements in a temporary virtual environment and rerun the suite. |
