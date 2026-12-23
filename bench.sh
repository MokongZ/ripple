#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
if ! command -v mvn >/dev/null; then export PATH="/Applications/IntelliJ IDEA.app/Contents/plugins/maven-plugin/lib/maven3/bin:$PATH"; fi
if ! command -v initdb >/dev/null; then export PATH="/Library/PostgreSQL/17/bin:$PATH"; fi
if [[ -z "${JAVA_HOME:-}" && -d "/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home" ]]; then
    export JAVA_HOME="/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home"
    export PATH="$JAVA_HOME/bin:$PATH"
fi
jar="ripple-benchmark/target/ripple-benchmark-0.3.0-SNAPSHOT.jar"
mvn -B -ntp -o -pl ripple-benchmark -am -DskipTests package
work=$(mktemp -d /tmp/ripplebench.XXXXXXXX)
port=${PG_BENCH_PORT:-56495}
pass=$(openssl rand -hex 24)
echo "$pass" > "$work/pass"
initdb -D "$work/db" -U ripple --pwfile="$work/pass" --auth-host=scram-sha-256 --auth-local=trust >/dev/null
pg_ctl -D "$work/db" -l "$work/log" -o "-k $work -h 127.0.0.1 -p $port" -w start >/dev/null
trap 'pg_ctl -D "$work/db" -m fast -w stop >/dev/null; rm -rf "$work"' EXIT
PGPASSWORD="$pass" psql -X -h 127.0.0.1 -p "$port" -U ripple -d postgres -v ON_ERROR_STOP=1 -f ripple-storage-postgresql/src/main/resources/ripple.sql >/dev/null
PGPASSWORD="$pass" psql -X -h 127.0.0.1 -p "$port" -U ripple -d postgres -v ON_ERROR_STOP=1 -c "CREATE TABLE ripple_benchmark_disposable (id INT)" >/dev/null
java -jar "$jar" --purge=true \
    "$@" \
    --storage=postgresql \
    --url="jdbc:postgresql://127.0.0.1:$port/postgres" \
    --user=ripple \
    --password="$pass"
