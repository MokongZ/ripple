#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
jar=ripple-example/target/ripple-example-0.2.0-SNAPSHOT.jar
if [[ ! -f "$jar" ]]; then
    mvn -B -ntp -pl ripple-example -am package
fi
exec java -jar "$jar" --ripple.storage.path="${1:-./ripple-demo.db}"
