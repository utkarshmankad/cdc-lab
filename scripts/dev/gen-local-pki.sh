#!/usr/bin/env bash
# Creates the certificates of the TLS stack (docker-compose.tls.yml, security.md section 1.1).
#
# Everything is generated here and now into .pki/, which Git ignores. Nothing is ever committed.
# openssl and keytool come from the brokers' pinned image, in a container without a network, so the
# result does not depend on the host. Running it again replaces every certificate: recreate the
# TLS stack afterwards.
#
#   cluster CA   ZooKeeper, the brokers and lab-admin (the operator's certificate for scripts).
#                ZooKeeper and the brokers' internal listener trust no other CA.
#   service CA   everything else. Clients trust both CAs.
#
# .pki/<service>/ is mounted at /pki of that service alone:
#   tls.crt, tls.key, keystore.p12   its certificate and private key
#   ca.pem, truststore.p12           both CAs
#   cluster-truststore.p12           the cluster CA (ZooKeeper and brokers only)
# .pki/ca/ holds ca.pem alone, for clients without a certificate.
#
# Containers run as many different users, so files are readable by all. On the host, .pki/ itself is
# closed to other users. The CA keys are deleted as soon as the last certificate is signed.
#
# Usage: gen-local-pki.sh
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
target="$repo/.pki"
image="$(sed -n 's/^  image: \(confluentinc\/cp-kafka:.*\)$/\1/p' "$repo/docker-compose.yml")"
[[ "$image" == *@sha256:* ]] || { echo "gen-local-pki: no pinned cp-kafka image in docker-compose.yml" >&2; exit 1; }

umask 077
mkdir -p "$target"
chmod 0700 "$target"

# shellcheck disable=SC2016 # expanded by the bash inside the container
generate='
set -euo pipefail
umask 022
days=90
# The stores hold nothing that the files beside them do not show, so this password protects
# nothing. Java wants one.
store=changeit
cas="$(mktemp -d)"
out=/out/.new
rm -rf "$out"
mkdir "$out"

ca() {
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 -days "$days" \
    -subj "/CN=cdc-lab local $1 CA" -keyout "$cas/$1.key" -out "$cas/$1.pem" 2>/dev/null
}
truststore() { # FILE CA...
  local file="$1" ca
  shift
  for ca; do
    keytool -importcert -noprompt -alias "$ca" -file "$cas/$ca.pem" \
      -keystore "$file" -storetype PKCS12 -storepass "$store" 2>/dev/null
  done
}
leaf() { # CA NAME
  local ca="$1" name="$2" dir="$out/$2"
  mkdir "$dir"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$name" \
    -keyout "$dir/tls.key" -out "$cas/leaf.csr" 2>/dev/null
  # Compose also answers reverse lookups, which ZooKeeper uses, with the network name appended.
  printf "%s\n" "basicConstraints=critical,CA:FALSE" "keyUsage=critical,digitalSignature" \
    "extendedKeyUsage=serverAuth,clientAuth" "subjectAltName=DNS:$name,DNS:$name.cdc-net" >"$cas/leaf.ext"
  openssl x509 -req -sha256 -days "$days" -in "$cas/leaf.csr" -CA "$cas/$ca.pem" -CAkey "$cas/$ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -extfile "$cas/leaf.ext" -out "$dir/tls.crt" 2>/dev/null
  openssl pkcs12 -export -name "$name" -in "$dir/tls.crt" -inkey "$dir/tls.key" \
    -out "$dir/keystore.p12" -passout "pass:$store"
  cat "$cas/cluster.pem" "$cas/service.pem" >"$dir/ca.pem"
  cp "$cas/all.p12" "$dir/truststore.p12"
  if [[ "$ca" == cluster ]]; then cp "$cas/cluster.p12" "$dir/cluster-truststore.p12"; fi
  chmod 0644 "$dir"/*
}

ca cluster
ca service
truststore "$cas/all.p12" cluster service
truststore "$cas/cluster.p12" cluster
for name in zookeeper-1 zookeeper-2 zookeeper-3 kafka-1 kafka-2 kafka-3 lab-admin; do
  leaf cluster "$name"
done
for name in schema-registry connect-1 connect-2 connect-3 postgres-source postgres-control-plane \
  minio iceberg-rest cdc-sink control-plane-api traffic-generator kafka-ui; do
  leaf service "$name"
done
mkdir "$out/ca"
cat "$cas/cluster.pem" "$cas/service.pem" >"$out/ca/ca.pem"
rm -rf "$cas"

find /out -mindepth 1 -maxdepth 1 ! -name .new -exec rm -rf {} +
mv "$out"/* /out/
rmdir "$out"
'
docker run --rm --network none --memory 256m --user "$(id -u):$(id -g)" --workdir /out \
  -v "$target:/out" --entrypoint bash "$image" -c "$generate"
echo "gen-local-pki: certificates for $(find "$target" -name tls.crt | wc -l | tr -d ' ') services in $target, valid for 90 days"
