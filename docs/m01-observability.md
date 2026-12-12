# M01: shared observability

`common-observability` is a Java 21 library, independent of the future HTTP, Kafka, and Iceberg services. It introduces no service containers. Use the repository Maven wrapper with a Java 21 JDK selected in `JAVA_HOME`.

## Build and verification

```sh
./mvnw -B -ntp spotless:check checkstyle:check
./mvnw -B -ntp clean verify -Pintegration
./mvnw -B -ntp -Pcoverage-gate compile jacoco:merge jacoco:check
```

The integration profile runs `RingBufferAppenderIT` against real Logback and concurrent executor threads. It requires no containers because this milestone has no database or streaming code. Unit and integration coverage are collected separately in `jacoco.exec` and `jacoco-it.exec`. The coverage profile requires both inputs before compilation and merges them per module; both line and branch ratios must reach 0.80. SpotBugs runs at **Low**, tightening the required Medium baseline and including every FindSecBugs SECURITY pattern without exclusions. Plugin versions and the Boot/Iceberg BOMs are pinned in the parent POM. The wrapper distribution is SHA-256 pinned and was verified against the Maven Central SHA-512 checksum.

The `contracts` profile selects `*ContractIT` suites when API/Avro contracts arrive. Phase 8 remains not applicable until its OpenAPI capability marker exists; this milestone does not claim API or Avro contract verification.

## Request logging

Open a scope on the request thread and close it with try-with-resources:

```java
try (var logs = RequestLogBuffer.open(CorrelationId.fromHeader(correlationHeader))) {
  logger.info("Request accepted");
  return ErrorResponse.from("INTERNAL_ERROR", "Request failed", logs);
}
```

The scope validates or generates a UUID, sets the `correlationId` MDC key, and restores the previous scope and MDC value on close, including exceptional exits. Each scope retains its own last 50 sanitized, immutable breadcrumbs. It ignores mismatched correlation IDs and records submitted after close. Closing on another thread or out of nesting order fails explicitly. Snapshots remain readable after close, but the scope is removed from the thread-local context so thread-pool reuse cannot retain it.

Attach the ring appender synchronously, before any asynchronous logging boundary. An async worker does not inherit the request scope. For explicit cross-thread work, pass the request context and submit `LogEntry` values through `record`; only entries with the matching correlation ID are accepted. Do not use correlation IDs as metric labels.

Example application Logback configuration:

```xml
<configuration>
  <appender name="REQUEST" class="com.cdclab.observability.RingBufferAppender"/>
  <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
    <encoder class="ch.qos.logback.core.encoder.LayoutWrappingEncoder">
      <layout class="com.cdclab.observability.SanitizingLayout"/>
    </encoder>
  </appender>
  <root level="INFO">
    <appender-ref ref="REQUEST"/>
    <appender-ref ref="CONSOLE"/>
  </root>
</configuration>
```

Use `SanitizingLayout` for every console/file destination instead of a raw message or exception pattern. It shares the same `LogEntry`/`LogSanitizer` boundary as the ring appender. Formatted arguments, exception text, logger identity, and the correlation ID are sanitized before emission. No raw Logback event is retained in the request buffer. Redaction covers authorization schemes, Bearer tokens, JWTs, credential key/value pairs (including quoted values), JDBC URLs, email-like strings, international phone numbers and contiguous card-length numbers. Synthetic data remains mandatory: heuristic redaction is not permission to log arbitrary PII.

Each text field and diagnostic dump is capped at 8,192 characters. Input processing is capped at 16,384 characters; control characters are normalized before redaction. The JSON error envelope always has `errorCode`, `message`, `logs`, and a non-null `logsDump`; mixed-correlation breadcrumb lists are rejected. A request with no logs produces an empty list and dump. Jackson 3 serialization is tested with the Boot-managed mapper.

Call `CommonMetrics.configure(registry, application, instance)` once at startup before registering meters. Only stable service/instance labels of at most 64 characters are accepted; request-specific tags would create unbounded cardinality.

## Diagnostic record

- **Formatter:** Spotless 3.12.0 with google-java-format 1.37.0 failed with `InvocationTargetException` for every source while standalone formatting worked. Tentative cause: formatter adapter/API mismatch (medium confidence). Pinning Spotless's documented 2.0.0 default resolved the failure; formatting checks now pass without suppressions.
- **Test resource lifecycle:** Java compilation rejected try-with-resources for Logback `LoggerContext` and Micrometer `SimpleMeterRegistry`, which do not implement `AutoCloseable`. Explicit `finally` cleanup fixes the test harness; compilation passes with `-Werror`.
- **Redaction:** Regression tests detected an over-possessive email-domain pattern and repeated regex scans over a long non-secret string. Simplifying email matching and anchoring credential candidates to key boundaries corrected the output and bounded runtime. The adversarial-input timeout test remains enabled.
- **Static analysis:** FindSecBugs flagged normalization after redaction; SpotBugs flagged synchronization on the exposed buffer object. Normalization now precedes redaction, and buffer state uses a private lock. Reanalysis reports zero findings at Low.

These were development/build failures before a service stack existed. The Compose incident checklist is not applicable; no containers, offsets, replication slots, or persistent data were mutated.

## Dependency scan and approved license selection

Run the same vulnerability/license scan and exact policy check as Phase 11:

```sh
trivy fs --scanners vuln,license --severity HIGH,CRITICAL --ignore-unfixed --format json --output /tmp/cdc-dependencies.json .
python3 -I scripts/ci/lib/dependency_policy.py /tmp/cdc-dependencies.json config/dependency-license-exceptions.json
```

The first scan hit Maven Central HTTP 429 because Trivy could not see the temporary Maven cache. Populating the standard `~/.m2/repository` cache resolved dependency lookup. The scan then reported Logback's optional LGPL license. The owner approved selecting EPL-2.0 instead; the exact package/version/path/expiry exception and its regression tests are documented in architecture.md §8. Scanner failures remain fatal, and the report checker rejects every remaining vulnerability finding. No CVE exception was needed.

- **First remote Phase 11 run:** Maven Central returned HTTP 429 while Trivy resolved an imported Kotlin BOM. The build job had succeeded, but the independent dependency job did not restore the Maven cache. Tentative RCA: repeated uncached BOM traversal triggered repository throttling (high confidence from the scanner error and missing cache setup). Phase 11 now restores the same Java/Maven cache and runs wrapper `test-compile` to populate the full model and dependencies before scanning. Vulnerability/license thresholds and failure handling are unchanged; remote CI re-verifies the fix.

- **Remote Phase 13 dependency resolution:** The next run passed integration tests, CodeQL and dependency scanning, but Maven Central returned HTTP 429 for the JaCoCo plugin before coverage analysis began. The setup-java cache had been saved by the earlier formatting phase and was immutable, so it lacked later plugin downloads. Phase 7 now uploads only its resolved Maven repository (no settings or credentials), retained for one day; Phase 13 restores that same-run artifact before merging the original unit/integration coverage data. This removes repeated plugin retrieval without changing the coverage threshold or assertions.
