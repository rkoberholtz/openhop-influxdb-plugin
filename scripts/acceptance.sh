#!/usr/bin/env bash
# Run the catalogue reviewer's acceptance checks against a plugin wheel.
#
# The checks live in the openHop plugin catalogue (docs/plugin-testing.md,
# acceptance/influxdb/, scripts/run_influxdb_acceptance.py). This script follows
# that guide's "Reproduce the reviewed release" steps, in a scratch directory.
#
# Usage:
#   scripts/acceptance.sh                  # the single wheel in dist/ (pre-release)
#   scripts/acceptance.sh dist/x.whl       # a given wheel file
#   scripts/acceptance.sh 0.2.6            # download the published GitHub release
#
# Environment:
#   PYTHONS          Python versions to run (default "3.10 3.11")
#   CATALOGUE_REF    catalogue branch, tag or commit (default main)
#   REPEATER_SOURCE  Repeater checkout for the stream checks (default repeater-source/)
#   SECTIONS         space-separated subset of: writer lifecycle runtime streams
#
# Needs git, curl, uv and shasum. Exits non-zero if any check fails, is skipped
# or isn't collected. Results (pytest.log, pytest.xml, receipt.json) stay in the
# printed directory; receipts contain local paths, so redact before posting.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
GITHUB_REPO="rkoberholtz/openhop-influxdb-plugin"
CATALOGUE_URL="https://github.com/openhop-dev/openhop-plugin-catalogue.git"
PYTHONS="${PYTHONS:-3.10 3.11}"
CATALOGUE_REF="${CATALOGUE_REF:-main}"
REPEATER_SOURCE="${REPEATER_SOURCE:-$ROOT/repeater-source}"
SECTIONS="${SECTIONS:-}"

# die is only used before any check runs, so its scratch dir holds nothing to keep.
die() { echo "acceptance: $*" >&2; [[ -n "${WORK:-}" ]] && rm -rf -- "$WORK"; exit 1; }
for tool in git curl uv shasum; do
  command -v "$tool" >/dev/null || die "$tool is required"
done
[[ -d "$REPEATER_SOURCE/.git" ]] || die "no Repeater checkout at $REPEATER_SOURCE (set REPEATER_SOURCE)"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/influxdb-acceptance.XXXXXX")"
mkdir -p "$WORK/tmp"
export TMPDIR="$WORK/tmp"

target="${1:-}"
if [[ -z "$target" ]]; then
  shopt -s nullglob
  wheels=("$ROOT"/dist/*.whl)
  shopt -u nullglob
  [[ ${#wheels[@]} -eq 1 ]] || die "expected exactly one wheel in dist/, found ${#wheels[@]}; run ./build_wheel.sh or pass one"
  target="${wheels[0]}"
fi

if [[ -f "$target" ]]; then
  WHEEL_NAME="$(basename -- "$target")"
  cp -- "$target" "$WORK/$WHEEL_NAME"
  SOURCE="local file $target"
elif [[ "$target" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  v="${target#v}"
  WHEEL_NAME="openhop_influxdb_plugin-${v}-py3-none-any.whl"
  url="https://github.com/$GITHUB_REPO/releases/download/v${v}/${WHEEL_NAME}"
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --max-time 120 --max-filesize 52428800 --output "$WORK/$WHEEL_NAME" "$url"
  SOURCE="$url"
else
  die "not a wheel file or X.Y.Z version: $target"
fi

# The runner checks the installed version, so take it from the wheel's name.
VERSION="$(sed -nE 's/^openhop_influxdb_plugin-([^-]+)-.*\.whl$/\1/p' <<<"$WHEEL_NAME")"
[[ -n "$VERSION" ]] || die "unexpected wheel name: $WHEEL_NAME"
SHA256="$(shasum -a 256 "$WORK/$WHEEL_NAME" | cut -d' ' -f1)"

git clone --quiet --filter=blob:none --no-checkout "$CATALOGUE_URL" "$WORK/catalogue"
git -C "$WORK/catalogue" -c advice.detachedHead=false checkout --quiet --detach "$CATALOGUE_REF"
CATALOGUE_SHA="$(git -C "$WORK/catalogue" rev-parse HEAD)"
REPEATER_SHA="$(git -C "$REPEATER_SOURCE" rev-parse HEAD)"

section_args=()
for s in $SECTIONS; do section_args+=(--section "$s"); done

echo "wheel:     $SOURCE"
echo "version:   $VERSION"
echo "sha256:    $SHA256"
echo "catalogue: $CATALOGUE_SHA"
echo "repeater:  $REPEATER_SHA"

status=0
for py in $PYTHONS; do
  venv="$WORK/python-$py"
  uv venv --quiet --python "$py" "$venv"
  uv pip install --quiet --python "$venv/bin/python" "$WORK/$WHEEL_NAME" 'pytest==9.1.1'
  echo "--- Python $py"
  if env -u PYTHONPATH -u PYTHONHOME "$venv/bin/python" \
      "$WORK/catalogue/scripts/run_influxdb_acceptance.py" \
      --python "$venv/bin/python" --expected-version "$VERSION" \
      --repeater-source "$REPEATER_SOURCE" \
      --output "$WORK/acceptance-$py" ${section_args[@]+"${section_args[@]}"} \
      >"$WORK/runner-$py.log" 2>&1; then
    result=PASS
  else
    result=FAIL
    status=1
  fi
  summary="$(grep -E '^[0-9]+ (passed|failed)|(passed|failed|error).* in [0-9.]+s' \
    "$WORK/acceptance-$py/pytest.log" 2>/dev/null | tail -1 || true)"
  echo "$result  ${summary:-see $WORK/runner-$py.log}"
done

echo "results:   $WORK"
exit "$status"
