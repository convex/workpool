#!/bin/sh
# Usage: spec/run.sh <config>.cfg [extra TLC flags]
# Model-checks spec/Workpool.tla with TLC. Needs Java and tla2tools.jar
# (https://github.com/tlaplus/tlaplus/releases); set TLA_JAR to its path.
cd "$(dirname "$0")" || exit 1
JAVA="${JAVA:-java}"
JAR="${TLA_JAR:-$HOME/.cache/tla/tla2tools.jar}"
cfg="$1"; shift
exec "$JAVA" -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -deadlock -noGenerateSpecTE -workers auto \
  -metadir "${TMPDIR:-/tmp}/tlc-workpool-$$" -config "$cfg" "$@" "${SPEC:-Workpool}.tla"
