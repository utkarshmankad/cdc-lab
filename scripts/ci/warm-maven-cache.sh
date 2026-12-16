#!/usr/bin/env bash
# Phase 4 - download everything the Maven jobs of one CI run need, so that the shared cache is complete.
# Runs only when there is no cache for the current POMs (.github/ci-cd-rules.md section 4.4).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

# The plugins of every profile, and most dependencies.
./mvnw -B -ntp -q dependency:go-offline -Pintegration,contracts,coverage-gate
# go-offline picks a few other versions than a build does, so let a build resolve them too.
./mvnw -B -ntp -q test-compile
# Some plugins fetch artifacts only while they run: the JUnit provider (Surefire and Failsafe) and
# FindSecBugs (SpotBugs). Using them on the smallest module avoids repeating their versions here.
./mvnw -B -ntp -q test spotbugs:check -pl modules/common-observability
# The POMs of project-built images are outside the reactor. Phase 11 resolves them with strict checksums.
for pom in infra/*/pom.xml; do
  ./mvnw -B -ntp -q -C -f "$pom" dependency:resolve
done
