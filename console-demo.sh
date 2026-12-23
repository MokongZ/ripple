#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
if ! command -v mvn >/dev/null; then export PATH="/Applications/IntelliJ IDEA.app/Contents/plugins/maven-plugin/lib/maven3/bin:$PATH"; fi
if [[ -z "${JAVA_HOME:-}" && -d "/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home" ]]; then
    export JAVA_HOME="/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home"
    export PATH="$JAVA_HOME/bin:$PATH"
fi

db="${1:-./ripple-demo.db}"
bash demo.sh "$db"

console_jar="ripple-console/target/ripple-console-0.3.0-SNAPSHOT.jar"
if [[ ! -f "$console_jar" ]]; then
    mvn -B -ntp -pl ripple-console -am -DskipTests package
fi

export RIPPLE_CONSOLE_STORAGE=file
export RIPPLE_CONSOLE_FILE="$db"
export RIPPLE_CONSOLE_PORT="${RIPPLE_CONSOLE_PORT:-8787}"
export RIPPLE_CONSOLE_TOKEN="${RIPPLE_CONSOLE_TOKEN:-$(openssl rand -hex 24)}"

echo "============================================================"
echo "RippleMQ Console URL : http://127.0.0.1:${RIPPLE_CONSOLE_PORT}"
echo "Access Token         : ${RIPPLE_CONSOLE_TOKEN}"
echo "SQLite File          : ${RIPPLE_CONSOLE_FILE}"
echo "============================================================"
exec java -jar "$console_jar"
