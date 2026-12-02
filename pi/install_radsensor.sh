#!/usr/bin/env bash
# Install/replace the radsensor systemd service with radiation_monitor.py.
# Run on the Raspberry Pi:  sudo bash install_radsensor.sh
set -euo pipefail

SVC=radsensor
RUN_USER=${RUN_USER:-dertown}
HERE=$(cd "$(dirname "$0")" && pwd)
SRC=${SRC:-$HERE/radiation_monitor.py}
DEST_DIR=/opt/radsensor
ENV_FILE=/etc/radsensor.env
UNIT=/etc/systemd/system/${SVC}.service
BACKUP=/root/${SVC}-backup-$(date +%Y%m%d-%H%M%S)

[ "$(id -u)" -eq 0 ] || { echo "Run with sudo"; exit 1; }
[ -f "$SRC" ] || { echo "Missing $SRC"; exit 1; }

echo "== Backing up current service to $BACKUP"
mkdir -p "$BACKUP"
systemctl cat "$SVC" > "$BACKUP/unit.txt" 2>&1 || echo "(no systemd unit found for $SVC)"
cat "$BACKUP/unit.txt"
[ -f "$UNIT" ] && cp -a "$UNIT" "$BACKUP/"
[ -d "$UNIT.d" ] && mv "$UNIT.d" "$BACKUP/dropins"   # overrides could shadow the new unit

echo "== Stopping old daemon"
systemctl stop "$SVC" 2>/dev/null || true

echo "== Installing code to $DEST_DIR"
install -d -o root -g root "$DEST_DIR"
install -m 0755 "$SRC" "$DEST_DIR/radiation_monitor.py"

echo "== Environment file"
if [ ! -f "$ENV_FILE" ]; then
  if [ -f "$HERE/radiation.env" ]; then
    install -m 0600 -o root -g root "$HERE/radiation.env" "$ENV_FILE"
  else
    read -rp  "Splunk HEC URL [https://192.168.1.13:8088/services/collector]: " URL
    read -rsp "Splunk HEC token: " TOKEN; echo
    cat > "$ENV_FILE" <<EOT
SPLUNK_HEC_URL=${URL:-https://192.168.1.13:8088/services/collector}
SPLUNK_HEC_TOKEN=$TOKEN
VERIFY_TLS=false
SPLUNK_INDEX=radsensor
EOT
    chmod 600 "$ENV_FILE"
  fi
fi

echo "== Writing unit $UNIT"
# StateDirectory/WorkingDirectory: lgpio creates pipe files in the CWD, and a
# non-root service cannot write to / (the systemd default).
cat > "$UNIT" <<EOT
[Unit]
Description=Radiation sensor (Geiger counter -> Splunk HEC)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$RUN_USER
SupplementaryGroups=gpio
StateDirectory=radsensor
WorkingDirectory=/var/lib/radsensor
EnvironmentFile=$ENV_FILE
ExecStart=/usr/bin/python3 -u $DEST_DIR/radiation_monitor.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOT

echo "== Starting"
systemctl daemon-reload
systemctl enable "$SVC"
systemctl restart "$SVC"
sleep 15
systemctl --no-pager status "$SVC" || true
journalctl -u "$SVC" -n 20 --no-pager
echo "Rollback files are in $BACKUP"
