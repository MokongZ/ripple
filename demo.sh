#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
source ./project-version.sh
jar=ripple-example/target/ripple-example-${ripple_version}.jar
if [[ ! -f "$jar" ]]; then
    mvn -B -ntp -pl ripple-example -am package
fi
exec java -jar "$jar" --ripple.storage.path="${1:-./ripple-demo.db}"
