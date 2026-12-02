#!/usr/bin/env bash
# Builds the Decky "Install from ZIP" package: release/potato-deals-vX.Y.Z.zip
# The ZIP contains exactly one top-level folder, potato-deals/.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

for cmd in node npm python3 zip; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Missing required command: $cmd" >&2
    exit 1
  fi
done

VERSION="$(node -p "require('./package.json').version")"
PLUGIN_VERSION="$(node -p "require('./plugin.json').version")"
if [[ "$VERSION" != "$PLUGIN_VERSION" ]]; then
  echo "Version mismatch: package.json=$VERSION plugin.json=$PLUGIN_VERSION" >&2
  exit 1
fi

echo "[1/6] Install dependencies"
npm ci --no-audit --no-fund

echo "[2/6] Type check"
npm run typecheck

echo "[3/6] Python syntax check and tests"
python3 -m py_compile main.py backend/*.py
python3 -m unittest discover -s tests

echo "[4/6] Build frontend"
npm run build

echo "[5/6] Assemble package"
STAGE="release/_stage"
PKG="$STAGE/potato-deals"
rm -rf "$STAGE"
mkdir -p "$PKG/backend" "$PKG/dist" "$PKG/assets"
cp main.py plugin.json package.json LICENSE README.md "$PKG/"
cp backend/*.py "$PKG/backend/"
cp dist/index.js "$PKG/dist/"
cp assets/icon.svg "$PKG/assets/"

echo "[6/6] Create ZIP"
ZIP="release/potato-deals-v${VERSION}.zip"
rm -f "$ZIP"
(cd "$STAGE" && COPYFILE_DISABLE=1 zip -qrX "../potato-deals-v${VERSION}.zip" potato-deals)
rm -rf "$STAGE"

echo
unzip -l "$ZIP"
echo "Created $ZIP"
