#!/usr/bin/env bash
# Install or upgrade the FineEdge service on a Linux batch server (systemd, Java 17+).
#   sudo ./install.sh finedge-ingestion-1.0.0.jar            # install/upgrade the jar + unit (does NOT touch the database)
#   sudo ./install.sh --migrate finedge-ingestion-1.0.0.jar  # same, then apply pending finedge_ migrations once and exit
set -euo pipefail
MIGRATE=0; [ "${1:-}" = "--migrate" ] && { MIGRATE=1; shift; }
JAR="${1:?path to finedge-ingestion jar}"
command -v java >/dev/null || { echo "Java 17+ is required (e.g. apt install openjdk-21-jre-headless)"; exit 1; }
id finedge >/dev/null 2>&1 || useradd --system --home /opt/finedge --shell /usr/sbin/nologin finedge
install -d -o finedge -g finedge /opt/finedge
install -d -m 750 /etc/finedge
install -o finedge -g finedge -m 644 "$JAR" /opt/finedge/finedge-ingestion.jar
install -m 644 "$(dirname "$0")/finedge.service" /etc/systemd/system/finedge.service
if [ ! -f /etc/finedge/finedge.env ]; then
  DOTENV="$(cd "$(dirname "$0")/../.." && pwd)/.env"
  if [ -f "$DOTENV" ]; then
    echo "Building /etc/finedge/finedge.env from $DOTENV"
    read -r -s -p "Choose a password for the service's 'admin' API user: " PW; echo
    [ -n "$PW" ] || { echo "Password must not be empty"; exit 1; }
    if command -v htpasswd >/dev/null; then HASH="$(htpasswd -bnBC 10 "" "$PW" | tr -d ':\n')"
    else HASH="$(PW="$PW" python3 -c 'import crypt,os;print(crypt.crypt(os.environ["PW"], crypt.mksalt(crypt.METHOD_BLOWFISH, rounds=1024)))' 2>/dev/null || true)"; fi
    [ -n "$HASH" ] || { echo "Cannot create a bcrypt hash: apt install -y apache2-utils  (provides htpasswd), then re-run"; exit 1; }
    python3 "$(dirname "$0")/make_env.py" "$DOTENV" /etc/finedge/finedge.env "$HASH"
  else
    install -m 600 "$(dirname "$0")/finedge.env.example" /etc/finedge/finedge.env
    echo "Created /etc/finedge/finedge.env from the template - fill it in, then re-run this script."; exit 0
  fi
fi
systemctl daemon-reload
if [ "$MIGRATE" = 1 ]; then
  echo "Applying finedge_ migrations (Flyway, migrate profile, exits when done)..."
  ( set -a; . /etc/finedge/finedge.env; set +a
    FINEDGE_FLYWAY_ENABLED=true FINEDGE_MIGRATE_CONFIRMED=true SPRING_PROFILES_ACTIVE=migrate \
      sudo -E -u finedge java -jar /opt/finedge/finedge-ingestion.jar )
fi
systemctl enable --now finedge
systemctl restart finedge
echo "Started. Health: curl -s http://127.0.0.1:8080/actuator/health/readiness   Logs: journalctl -u finedge -f"
