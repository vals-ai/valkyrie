#!/usr/bin/env bash
set -euo pipefail
source /opt/valkyrie/deployment.env
volume_serial=${DATA_VOLUME//-/}
device="/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${volume_serial}"
for attempt in $(seq 1 180); do
    [ ! -b "$device" ] || break
    [ ! -b /dev/xvdf ] || { device=/dev/xvdf; break; }
    sleep 1
done
[ -b "$device" ]
probe_status=0
blkid -p "$device" || probe_status=$?
case "$probe_status" in
    0) ;;
    2) mkfs.ext4 "$device" ;;
    *) exit "$probe_status" ;;
esac
install -d -m 0700 /srv/valkyrie
uuid=$(blkid -s UUID -o value "$device")
grep -q "UUID=$uuid " /etc/fstab || echo "UUID=$uuid /srv/valkyrie ext4 defaults 0 2" >> /etc/fstab
mountpoint -q /srv/valkyrie || mount /srv/valkyrie
cat > /etc/systemd/system/valkyrie.service <<'UNIT'
[Unit]
Description=Private customer Valkyrie
Requires=docker.service network-online.target
After=docker.service network-online.target
RequiresMountsFor=/srv/valkyrie

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash /opt/valkyrie/start.sh
ExecStop=/usr/bin/docker stop --time 30 valkyrie-tracker valkyrie-control valkyrie-projects
ExecStop=/usr/bin/docker stop --time 30 valkyrie-postgres valkyrie-projects-postgres
TimeoutStartSec=1200

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now valkyrie.service
