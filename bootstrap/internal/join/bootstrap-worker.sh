#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# __NVKE_BOOTSTRAP_VARS__

: "${CA_CERT_PATH:?CA_CERT_PATH must be set}"
: "${BOOTSTRAP_KUBECONFIG:?BOOTSTRAP_KUBECONFIG must be set}"
: "${KUBELET_KUBECONFIG:?KUBELET_KUBECONFIG must be set}"
: "${KUBELET_CONFIG:?KUBELET_CONFIG must be set}"
: "${KUBELET_DROPIN_DIR:?KUBELET_DROPIN_DIR must be set}"
: "${CRI_SOCKET_PATH:=}"
: "${TLS_BOOTSTRAP_TIMEOUT:=300}"
: "${CLEANUP_BOOTSTRAP_KUBECONFIG:=false}"

log() { echo "[nvke-bootstrap] $*"; }
die() { echo "[nvke-bootstrap] ERROR: $*" >&2; exit 1; }

for f in "$CA_CERT_PATH" "$KUBELET_CONFIG" "$BOOTSTRAP_KUBECONFIG"; do
  [ -s "$f" ] || die "required file missing or empty: $f"
done
mkdir -p "$KUBELET_DROPIN_DIR"

if systemctl is-active --quiet systemd-resolved && [ -s /run/systemd/resolve/resolv.conf ]; then
  cat <<'EOF' >"${KUBELET_DROPIN_DIR}/00-nvke-resolv-conf.conf"
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
resolvConf: /run/systemd/resolve/resolv.conf
EOF
  chmod 0644 "${KUBELET_DROPIN_DIR}/00-nvke-resolv-conf.conf"
fi

if [ -n "$CRI_SOCKET_PATH" ]; then
  log "Waiting for CRI socket ${CRI_SOCKET_PATH}"
  elapsed=0
  while [ ! -S "$CRI_SOCKET_PATH" ]; do
    [ "$elapsed" -ge 60 ] && die "timed out waiting 60s for CRI socket at ${CRI_SOCKET_PATH}"
    sleep 1
    elapsed=$((elapsed + 1))
  done
fi

log "Starting kubelet service"
systemctl daemon-reload
systemctl enable kubelet
systemctl restart kubelet

log "Waiting up to ${TLS_BOOTSTRAP_TIMEOUT}s for TLS bootstrap (${KUBELET_KUBECONFIG})"
elapsed=0
while [ ! -s "$KUBELET_KUBECONFIG" ] || ! systemctl is-active --quiet kubelet; do
  if [ "$elapsed" -ge "$TLS_BOOTSTRAP_TIMEOUT" ]; then
    journalctl -u kubelet -n 50 --no-pager >&2 || true
    die "timed out waiting ${TLS_BOOTSTRAP_TIMEOUT}s for ${KUBELET_KUBECONFIG}"
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done
log "Kubelet TLS bootstrap succeeded"

if [ "$CLEANUP_BOOTSTRAP_KUBECONFIG" = "true" ]; then
  rm -f "$BOOTSTRAP_KUBECONFIG"
fi
