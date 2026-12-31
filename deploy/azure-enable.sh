#!/bin/bash
set -euo pipefail
cd "$HOME/iot"
bash setup.sh
umask 077
read -rp 'GitHub owner/repository: ' repo
[[ $repo =~ ^[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$ ]] || exit 1
read -rsp 'Fine-grained Actions read token: ' key
echo
printf '%s\n' "$repo" > repo
printf '%s\n' "$key" > token
unset key
sudo tee /etc/systemd/system/iot-release.service >/dev/null <<UNIT
[Unit]
After=docker.service network-online.target
[Service]
Type=oneshot
User=$USER
ExecStart=/bin/bash $HOME/iot/azure-pull.sh
TimeoutStartSec=30min
UNIT
sudo tee /etc/systemd/system/iot-release.timer >/dev/null <<UNIT
[Timer]
OnBootSec=90
OnUnitInactiveSec=5min
[Install]
WantedBy=timers.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --now iot-release.timer
sudo systemctl start iot-release.service
