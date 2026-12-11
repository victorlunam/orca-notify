#!/usr/bin/env bash
# Local quality gates: ruff, mypy --strict, pytest. No CI workflow is used on purpose.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
VENV="$ROOT/.venv"
PY="$VENV/bin/python"
STAMP="$VENV/.dev-installed"

if [[ ! -x "$PY" ]]; then
  if command -v uv >/dev/null 2>&1; then
    uv venv --quiet --python 3.12 "$VENV"
  elif command -v python3.12 >/dev/null 2>&1; then
    python3.12 -m venv "$VENV"
  else
    echo "check.sh: need uv or python3.12 on PATH" >&2
    exit 2
  fi
fi

WANT="$(sha256sum pyproject.toml | cut -d' ' -f1)"
if [[ ! -f "$STAMP" || "$(cat "$STAMP")" != "$WANT" ]]; then
  if command -v uv >/dev/null 2>&1; then
    uv pip install --quiet --python "$PY" -e '.[dev]'
  else
    "$PY" -m pip install --quiet -e '.[dev]'
  fi
  echo "$WANT" > "$STAMP"
fi

echo "== python: $("$PY" --version)"
echo "== ruff check"
"$VENV/bin/ruff" check src tests
echo "== mypy --strict"
"$VENV/bin/mypy" --strict
echo "== pytest"
"$PY" -m pytest
echo "== all checks passed"
