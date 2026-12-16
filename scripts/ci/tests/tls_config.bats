#!/usr/bin/env bats
# Invariants of the TLS stack (plan.md M16, security.md section 1.1). The running stack is checked by
# scripts/ci/smoke-tls.sh every night; this file catches a change that would open a link again.

load test_helper

setup() {
  MERGED="$BATS_TEST_TMPDIR/merged.json"
  docker compose --project-directory "$REPO_ROOT" --env-file "$REPO_ROOT/.env.example" \
    -f "$REPO_ROOT/docker-compose.yml" -f "$REPO_ROOT/docker-compose.tls.yml" \
    --profile '*' config --format json >"$MERGED"
}

# check PYTHON-CODE [ARG ...]: runs the code with the merged `services`.
check() {
  python3 -I -c '
import json, re, sys
services = json.load(open(sys.argv[1]))["services"]
code = sys.argv[2]
sys.argv = sys.argv[2:]
exec(code)' "$MERGED" "$@"
}

@test "no service of the TLS stack keeps an unencrypted address of a protected one" {
  check '
protected = r"(schema-registry|connect-\d|minio|iceberg-rest)"
for name, service in services.items():
    for key, value in (service.get("environment") or {}).items():
        assert not re.search("http://" + protected, value), (name, key)
        assert not re.search(r"zookeeper-\d:2181|PLAINTEXT|sslmode=disable", value), (name, key)
        if re.search(r"postgres-[a-z-]+:5432/", value):
            assert "sslmode=verify-full&sslrootcert=/pki/ca.pem" in value, (name, key)
'
}

@test "Kafka clients need a SCRAM account, and what no ACL allows is denied" {
  check '
for n in (1, 2, 3):
    env = services[f"kafka-{n}"]["environment"]
    assert env["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"] == "INTERNAL:SSL,CLIENT:SASL_SSL"
    assert env["KAFKA_LISTENER_NAME_INTERNAL_SSL_CLIENT_AUTH"] == "required"
    assert env["KAFKA_LISTENER_NAME_CLIENT_SASL_ENABLED_MECHANISMS"] == "SCRAM-SHA-512"
    assert env["KAFKA_AUTHORIZER_CLASS_NAME"] == "kafka.security.authorizer.AclAuthorizer"
    assert "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND" not in env
    assert env["KAFKA_SUPER_USERS"] == "User:kafka-1;User:kafka-2;User:kafka-3;User:lab-admin"
    assert env["KAFKA_SSL_TRUSTSTORE_LOCATION"] == "/pki/cluster-truststore.p12"
for name in ("schema-registry", "cdc-sink", "connect-1", "control-plane-api", "kafka-exporter", "kafka-ui"):
    depends = services[name]["depends_on"]
    assert "kafka-access" in depends or "schema-registry" in depends, name
'
}

@test "every server accepts TLS 1.3 only" {
  check '
for n in (1, 2, 3):
    zookeeper = services[f"zookeeper-{n}"]["environment"]
    assert zookeeper["ZOOKEEPER_SSL_ENABLED_PROTOCOLS"] == zookeeper["ZOOKEEPER_SSL_QUORUM_ENABLED_PROTOCOLS"] == "TLSv1.3"
    assert zookeeper["ZOOKEEPER_SSL_CLIENT_AUTH"] == "need" and zookeeper["ZOOKEEPER_SSL_QUORUM"] == "true"
    assert zookeeper["ZOOKEEPER_CLIENT_PORT"] == "0"
    assert services[f"kafka-{n}"]["environment"]["KAFKA_SSL_ENABLED_PROTOCOLS"] == "TLSv1.3"
    connect = services[f"connect-{n}"]["environment"]
    assert connect["CONNECT_LISTENERS_HTTPS_SSL_ENABLED_PROTOCOLS"] == "TLSv1.3"
    assert connect["CONNECT_LISTENERS_HTTPS_SSL_CLIENT_AUTH"] == "required"
    assert connect["CONNECT_LISTENERS_HTTPS_SSL_TRUSTSTORE_LOCATION"] == "/pki/control-truststore.p12"
registry = services["schema-registry"]["environment"]
assert registry["SCHEMA_REGISTRY_SSL_ENABLED_PROTOCOLS"] == "TLSv1.3"
assert registry["SCHEMA_REGISTRY_SSL_CLIENT_AUTHENTICATION"] == "REQUIRED"
'
  grep -q 'ssl_min_protocol_version=TLSv1.3' "$REPO_ROOT/infra/tls/postgres-entrypoint.sh"
  grep -q 'setIncludeProtocols("TLSv1.3")' "$REPO_ROOT/infra/iceberg-rest/src/com/cdclab/catalog/TlsCatalogServer.java"
  [ "$(grep -cEv '^(#|local |hostssl )' "$REPO_ROOT/infra/tls/pg_hba.conf")" -eq 0 ]
}

@test "a service sees no private key but its own, and no password is an argument" {
  check '
for name, service in services.items():
    mounts = [v["source"].split("/.pki/")[1].split("/")[0] for v in service.get("volumes", []) if "/.pki/" in v.get("source", "")]
    assert set(mounts) <= {name, "ca"} or (name, mounts) == ("kafka-access", ["lab-admin"]), (name, mounts)
    assert "local-dev-only" not in json.dumps([service.get("command"), service.get("entrypoint")]), name
'
}

@test "certificates are generated into a directory that Git ignores" {
  cd "$REPO_ROOT"
  git check-ignore -q .pki/kafka-1/tls.crt
  [ -z "$(git ls-files .pki)" ]
  grep -q 'target="$repo/.pki"' scripts/dev/gen-local-pki.sh
  grep -q -- '--network none' scripts/dev/gen-local-pki.sh
}
