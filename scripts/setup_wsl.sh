#!/usr/bin/env bash
# Ubuntu/WSL setup. Use --skip-system when native tools are already installed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SKIP_SYSTEM=false
case "${1:-}" in
  --skip-system) SKIP_SYSTEM=true ;;
  "") ;;
  *) echo "Usage: bash scripts/setup_wsl.sh [--skip-system]" >&2; exit 2 ;;
esac
cd "$ROOT"
if ! "$SKIP_SYSTEM"; then
  . /etc/os-release
  [ "$ID" = ubuntu ] || { echo "Use Ubuntu/WSL, or install dependencies and pass --skip-system." >&2; exit 1; }
  sudo apt-get update
  sudo apt-get install -y python3 python3-venv python3-pip postgresql postgresql-contrib \
    curl ca-certificates gnupg gawk openjdk-8-jdk-headless
  if ! command -v mongod >/dev/null; then
    case "$VERSION_CODENAME" in
      jammy) MONGO_VER=7.0 ;;
      noble) MONGO_VER=8.0 ;;
      *) echo "No MongoDB APT repository configured for $VERSION_CODENAME. Install mongod separately or use Ubuntu 22.04/24.04, then rerun --skip-system." >&2; exit 1 ;;
    esac
    curl -fsSL "https://pgp.mongodb.com/server-$MONGO_VER.asc" | sudo gpg --dearmor --yes -o "/usr/share/keyrings/mongodb-server-$MONGO_VER.gpg"
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/usr/share/keyrings/mongodb-server-$MONGO_VER.gpg] https://repo.mongodb.org/apt/ubuntu $VERSION_CODENAME/mongodb-org/$MONGO_VER multiverse" \
      | sudo tee "/etc/apt/sources.list.d/mongodb-org-$MONGO_VER.list" >/dev/null
    sudo apt-get update
    sudo apt-get install -y mongodb-org
  fi
fi
PYTHON_BIN="${PYTHON_BIN:-python3}"
"$PYTHON_BIN" -c 'import sys, tarfile; sys.exit(0 if sys.version_info >= (3, 11, 4) and hasattr(tarfile, "data_filter") else "Setup requires Python 3.11.4+ with tarfile extraction filters. Set PYTHON_BIN to a supported interpreter.")'
"$PYTHON_BIN" -m venv "$ROOT/.venv"
"$ROOT/.venv/bin/python" -m pip install -r "$ROOT/requirements.txt"
"$ROOT/.venv/bin/python" scripts/manage.py configure
"$ROOT/.venv/bin/python" scripts/manage.py start
echo "Setup complete. Run: source .venv/bin/activate"
echo "Then: python -m nasa_etl.validate --sample"
