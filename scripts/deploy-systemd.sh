#!/usr/bin/env bash

set -euo pipefail

SERVICE_NAME=${SERVICE_NAME:-recordings-queue-manager}
INSTALL_DIR=${INSTALL_DIR:-/opt/recordings-queue-manager}
BINARY_NAME=${BINARY_NAME:-queue-manager}
BUILD_PKG=${BUILD_PKG:-./cmd/queue-manager}
RUN_USER=${RUN_USER:-$(id -un)}
ENV_FILE=${ENV_FILE:-.env}
ENABLE=${ENABLE:-1}
START=${START:-1}

if [[ $(id -u) -eq 0 ]]; then
  SUDO=""
else
  if command -v sudo >/dev/null 2>&1; then
    SUDO="sudo"
  else
    echo "sudo is required when not running as root" >&2
    exit 1
  fi
fi

run() {
  if [[ -n "${SUDO}" ]]; then
    sudo "$@"
  else
    "$@"
  fi
}

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Options:
  -n, --service-name NAME   Systemd service name (default: ${SERVICE_NAME})
  -d, --install-dir DIR     Install directory (default: ${INSTALL_DIR})
  -b, --binary-name NAME    Binary name (default: ${BINARY_NAME})
  -p, --pkg PATH            Go package to build (default: ${BUILD_PKG})
  -u, --user USER           User to run the service as (default: ${RUN_USER})
  -e, --env-file PATH       .env file to deploy (default: ${ENV_FILE})
      --no-enable           Do not enable service on boot
      --no-start            Do not start/restart service after install
  -h, --help                Show this help message and exit

Environment overrides: SERVICE_NAME, INSTALL_DIR, BINARY_NAME, BUILD_PKG,
RUN_USER, ENV_FILE, ENABLE, START
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -n|--service-name) SERVICE_NAME="$2"; shift 2;;
    -d|--install-dir)  INSTALL_DIR="$2"; shift 2;;
    -b|--binary-name)  BINARY_NAME="$2"; shift 2;;
    -p|--pkg)          BUILD_PKG="$2"; shift 2;;
    -u|--user)         RUN_USER="$2"; shift 2;;
    -e|--env-file)     ENV_FILE="$2"; shift 2;;
    --no-enable)       ENABLE=0; shift;;
    --no-start)        START=0; shift;;
    -h|--help)         usage; exit 0;;
    *) echo "Unknown option: $1" >&2; usage; exit 1;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

echo "[systemd] Repo root: ${REPO_ROOT}"
echo "[systemd] Service:   ${SERVICE_NAME}"
echo "[systemd] Install:   ${INSTALL_DIR}"
echo "[systemd] Binary:    ${BINARY_NAME}"
echo "[systemd] Package:   ${BUILD_PKG}"
echo "[systemd] User:      ${RUN_USER}"

command -v go >/dev/null 2>&1 || { echo "go is required" >&2; exit 1; }
command -v systemctl >/dev/null 2>&1 || { echo "systemctl is required" >&2; exit 1; }

GOARCH_VALUE=$(go env GOARCH)

run mkdir -p "${INSTALL_DIR}"
run chown "${RUN_USER}":"${RUN_USER}" "${INSTALL_DIR}"

LOG_DIR="${INSTALL_DIR}/logs"
run mkdir -p "${LOG_DIR}"
run chown "${RUN_USER}":"${RUN_USER}" "${LOG_DIR}"

echo "[systemd] Building ${BUILD_PKG} -> ${INSTALL_DIR}/${BINARY_NAME}"
GOOS=linux GOARCH="${GOARCH_VALUE}" go build -o "${BINARY_NAME}" "${BUILD_PKG}"
run mv -f "${BINARY_NAME}" "${INSTALL_DIR}/${BINARY_NAME}"
run chmod 0755 "${INSTALL_DIR}/${BINARY_NAME}"

CONFIG_SRC_DIR="${REPO_ROOT}/config"
CONFIG_DEST_DIR="${INSTALL_DIR}/config"
if [[ -d "${CONFIG_SRC_DIR}" ]]; then
  echo "[systemd] Syncing config directory ${CONFIG_SRC_DIR} -> ${CONFIG_DEST_DIR}"
  run rm -rf "${CONFIG_DEST_DIR}"
  run mkdir -p "${CONFIG_DEST_DIR}"
  run cp -R "${CONFIG_SRC_DIR}/." "${CONFIG_DEST_DIR}/"
  run find "${CONFIG_DEST_DIR}" -type d -exec /bin/chmod 0755 {} +
  run find "${CONFIG_DEST_DIR}" -type f -exec /bin/chmod 0644 {} +
else
  echo "[systemd] WARNING: config directory not found at ${CONFIG_SRC_DIR}"
fi

if [[ -f "${ENV_FILE}" ]]; then
  echo "[systemd] Copying env file ${ENV_FILE} -> ${INSTALL_DIR}/.env"
  run cp -f "${ENV_FILE}" "${INSTALL_DIR}/.env"
  run chmod 0640 "${INSTALL_DIR}/.env"
  run chown "${RUN_USER}":"${RUN_USER}" "${INSTALL_DIR}/.env"
else
  echo "[systemd] No env file at ${ENV_FILE} (skipping)"
fi

UNIT_PATH="/etc/systemd/system/${SERVICE_NAME}.service"
echo "[systemd] Writing unit ${UNIT_PATH}"

# Expand variables into the unit content before writing the file
UNIT_CONTENT="$(cat <<UNIT
[Unit]
Description=Recordings Queue Manager (${SERVICE_NAME})
After=network.target

[Service]
Type=simple
User=${RUN_USER}
WorkingDirectory=${INSTALL_DIR}
ExecStart=${INSTALL_DIR}/${BINARY_NAME}
Restart=always
RestartSec=3
EnvironmentFile=-${INSTALL_DIR}/.env
Environment=DIALER_CONFIG_PATH=${INSTALL_DIR}/config/dialers.yaml

[Install]
WantedBy=multi-user.target
UNIT
)"

if [[ -n "${SUDO}" ]]; then
  printf "%s\n" "${UNIT_CONTENT}" | sudo tee "${UNIT_PATH}" >/dev/null
else
  printf "%s\n" "${UNIT_CONTENT}" | tee "${UNIT_PATH}" >/dev/null
fi

echo "[systemd] Reloading systemd daemon"
run systemctl daemon-reload

if [[ "${ENABLE}" == "1" ]]; then
  echo "[systemd] Enabling ${SERVICE_NAME}"
  run systemctl enable "${SERVICE_NAME}"
else
  echo "[systemd] Skipping enable step (--no-enable)"
fi

if [[ "${START}" == "1" ]]; then
  echo "[systemd] Restarting ${SERVICE_NAME}"
  run systemctl restart "${SERVICE_NAME}"
  run systemctl --no-pager --full status "${SERVICE_NAME}" || true
else
  if [[ -n "${SUDO}" ]]; then
    echo "[systemd] Install complete. Start with: sudo systemctl start ${SERVICE_NAME}"
  else
    echo "[systemd] Install complete. Start with: systemctl start ${SERVICE_NAME}"
  fi
fi

if [[ -n "${SUDO}" ]]; then
  echo "[systemd] Done. Logs: sudo journalctl -u ${SERVICE_NAME} -f"
else
  echo "[systemd] Done. Logs: journalctl -u ${SERVICE_NAME} -f"
fi