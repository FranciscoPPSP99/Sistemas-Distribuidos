#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# O único JAR externo necessário ao teste é Java-WebSocket.
JAR="${1:-/usr/share/java/java_websocket.jar}"
JAR="$(realpath "$JAR")"
EXTRA="${2:-}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/lider" "$TMP/replica"
CP="$TMP/lider:$JAR${EXTRA:+:$EXTRA}"
javac --release 17 -cp "$CP" -d "$TMP/lider" $(find tpf-lider/src/main/java -name '*.java' ! -name LeaderBot.java) testes/Integration.java testes/UnitChecks.java
javac --release 17 -d "$TMP/replica" $(find tpf-replica/src/main/java -name '*.java')
java -Dfile.encoding=UTF-8 -cp "$CP" tpf.UnitChecks
java -Dfile.encoding=UTF-8 -Dtpf.porto=18765 -Dtpf.selagemMs=300 -Dtpf.reconciliacao=500 -Dtpf.suspeita=600 -Dtpf.morta=1200 -Dtpf.ackTimeout=1000 -Dtpf.manifesto=500 -Dtpf.esperaManifesto=2500 -Dreplica.cp="$TMP/replica" -cp "$CP" tpf.Integration
