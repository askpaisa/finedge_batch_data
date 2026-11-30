#!/usr/bin/env bash
# Build from source ON the batch server and install/upgrade the service. Needs only a JDK 17+ (the Maven Wrapper fetches Maven).
#   sudo deploy/batch-server/build-and-install.sh            # build + install/upgrade + (re)start
#   sudo deploy/batch-server/build-and-install.sh --migrate  # same, and apply pending finedge_ migrations first
# Set RUN_TESTS=1 to run the test suite before installing (integration tests need FINEDGE_TEST_JDBC_URL pointing at a THROWAWAY PostgreSQL).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
command -v javac >/dev/null || { echo "A JDK 17+ is required to build (e.g. apt install openjdk-21-jdk-headless)"; exit 1; }
BUILD_USER="${SUDO_USER:-$(id -un)}"          # build as the invoking user, not root, so ~/.m2 and target/ stay theirs
if [ "${RUN_TESTS:-0}" = 1 ]; then GOALS="clean package"; else GOALS="clean package -DskipTests"; fi
echo "Building ($GOALS) as $BUILD_USER ..."
sudo -u "$BUILD_USER" env ${FINEDGE_TEST_JDBC_URL:+FINEDGE_TEST_JDBC_URL=$FINEDGE_TEST_JDBC_URL} ./mvnw -B -q $GOALS
JAR="$(ls target/finedge-ingestion-*.jar | grep -v original | head -1)"
echo "Built $JAR ($(du -h "$JAR" | cut -f1))"
exec "$ROOT/deploy/batch-server/install.sh" "$@" "$JAR"
