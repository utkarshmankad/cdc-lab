#!/bin/sh
# Without an argument: wait for the harness, which triggers each load run through the pipe once the
# source is registered and monitoring is ready. With "schema-evolve": evolve the schema and exit.
set -eu
# JAVA_OPTS is split on spaces on purpose (one flag per word).
run() {
  main="$1"
  shift
  # shellcheck disable=SC2086
  java $JAVA_OPTS -cp 'generator.jar:lib/*' "com.cdclab.traffic.$main" "$@"
}
case "${1-}" in
  "")
    mkfifo /tmp/flash-sale
    while read -r events </tmp/flash-sale; do run Generator "$events"; done
    ;;
  schema-evolve) run SchemaEvolve ;;
  *)
    echo "usage: traffic-generator [schema-evolve]" >&2
    exit 2
    ;;
esac
