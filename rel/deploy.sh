#!/bin/bash
# Build the release here (arm64, same Ubuntu as the gw host) and install it on infer-gw over loom-node.
# Config (/etc/infer-gw: env, models.json, keys.json) goes with --config.
set -euo pipefail; cd "$(dirname "$0")/.."
MIX_ENV=prod mix release --overwrite --quiet
tar czf /tmp/infer-gw.tgz -C _build/prod/rel/gw .
loom-node write infer-gw /tmp/infer-gw.tgz < /tmp/infer-gw.tgz
loom-node write infer-gw /tmp/infer-gw.service < rel/infer-gw.service
if [ "${1:-}" = --config ]; then
  for f in rel/env infra/models.json infra/keys.json; do loom-node write infer-gw /tmp/gw-$(basename $f) < $f; done
  loom-node exec infer-gw -- 'sudo mkdir -p /etc/infer-gw && for f in env models.json keys.json; do sudo install -m 640 -g ubuntu /tmp/gw-$f /etc/infer-gw/$f; rm /tmp/gw-$f; done'
fi
loom-node exec infer-gw -- 'sudo rm -rf /opt/infer-gw.new && sudo mkdir -p /opt/infer-gw.new && sudo tar xzf /tmp/infer-gw.tgz -C /opt/infer-gw.new && sudo rm -rf /opt/infer-gw && sudo mv /opt/infer-gw.new /opt/infer-gw && sudo install -m 644 /tmp/infer-gw.service /etc/systemd/system/infer-gw.service && sudo systemctl daemon-reload && sudo systemctl enable --now infer-gw && sudo systemctl restart infer-gw && sleep 3 && systemctl is-active infer-gw && journalctl -u infer-gw --no-pager -n 5'
