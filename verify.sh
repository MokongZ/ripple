#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
if ! command -v mvn >/dev/null; then export PATH="/Applications/IntelliJ IDEA.app/Contents/plugins/maven-plugin/lib/maven3/bin:$PATH"; fi
if ! command -v initdb >/dev/null; then export PATH="/Library/PostgreSQL/17/bin:$PATH"; fi
work=$(mktemp -d /tmp/ripplemq.XXXXXXXX)
port=${PG_TEST_PORT:-56483}
export RIPPLE_TEST_URL="jdbc:postgresql://127.0.0.1:$port/postgres"
export RIPPLE_TEST_PASS=$(openssl rand -hex 24)
echo "$RIPPLE_TEST_PASS" > "$work/pass"
initdb -D "$work/db" -U ripple --pwfile="$work/pass" --auth-host=scram-sha-256 --auth-local=trust >/dev/null
pg_ctl -D "$work/db" -l "$work/log" -o "-k $work -h 127.0.0.1 -p $port" -w start
trap 'pg_ctl -D "$work/db" -m fast -w stop' EXIT
PGPASSWORD="$RIPPLE_TEST_PASS" psql -X -h 127.0.0.1 -p "$port" -U ripple -d postgres -v ON_ERROR_STOP=1 -f ripple-storage-postgresql/src/main/resources/ripple.sql
run_maven() {
    if [[ -n "${RIPPLE_LOCAL_REPOSITORY:-}" ]]; then
        mvn -B -ntp "-Dmaven.repo.local=$RIPPLE_LOCAL_REPOSITORY" \
            "-Dmaven.repo.local.tail=$RIPPLE_DEPENDENCY_CACHE" "$@"
    else
        mvn -B -ntp "$@"
    fi
}
run_maven "${@:-verify}"
if [[ " $* " == *" install "* ]]; then
    run_maven -f smoke/pom.xml clean package
    SPRING_DATASOURCE_URL="$RIPPLE_TEST_URL" SPRING_DATASOURCE_USERNAME=ripple \
        SPRING_DATASOURCE_PASSWORD="$RIPPLE_TEST_PASS" \
        java -jar smoke/target/ripple-postgres-smoke-1.0.jar
fi
