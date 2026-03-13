#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
VENV_DIR="${PROJECT_DIR}/streaming-lab"

echo "=== Snowpipe Streaming BSON Ingestion - Setup ==="

# ── 1. Virtual environment ──────────────────────────────────────────────────
if [ ! -d "${VENV_DIR}" ]; then
    echo "[1/4] Creating virtual environment..."
    python3 -m venv "${VENV_DIR}"
else
    echo "[1/4] Virtual environment already exists."
fi

source "${VENV_DIR}/bin/activate"

echo "[2/4] Installing dependencies..."
pip install --quiet --upgrade pip
pip install --quiet snowpipe-streaming bson pymongo

echo "[3/4] Installed packages:"
pip show snowpipe-streaming | grep -E "^(Name|Version):"
pip show pymongo          | grep -E "^(Name|Version):"

# ── 2. RSA key pair ─────────────────────────────────────────────────────────
if [ ! -f "${PROJECT_DIR}/rsa_key.p8" ]; then
    echo "[4/4] Generating RSA key pair..."
    openssl genrsa 2048 2>/dev/null | \
        openssl pkcs8 -topk8 -inform PEM -out "${PROJECT_DIR}/rsa_key.p8" -nocrypt
    openssl rsa -in "${PROJECT_DIR}/rsa_key.p8" \
        -pubout -out "${PROJECT_DIR}/rsa_key.pub" 2>/dev/null
    echo "  Private key: ${PROJECT_DIR}/rsa_key.p8"
    echo "  Public  key: ${PROJECT_DIR}/rsa_key.pub"
else
    echo "[4/4] RSA key pair already exists — skipping."
fi

PUBLIC_KEY=$(cat "${PROJECT_DIR}/rsa_key.pub" | grep -v KEY- | tr -d '\n')
echo ""
echo "=== Setup complete ==="
echo ""
echo "Public key (assign to your Snowflake service-account user):"
echo "${PUBLIC_KEY}"
echo ""
echo "Next steps:"
echo "  1. Run the SQL in snowflake_setup.sql against your Snowflake account."
echo "  2. Fill in profile.json with your account details."
echo "  3. Run:  source ${VENV_DIR}/bin/activate"
echo "  4. Test: python3 ${PROJECT_DIR}/test_connection.py"
echo "  5. Stream BSON: python3 ${PROJECT_DIR}/stream_bson.py --help"
