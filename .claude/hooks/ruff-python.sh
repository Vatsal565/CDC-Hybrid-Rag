#!/usr/bin/env bash
# PostToolUse hook (Write|Edit): format and lint-fix the Python file Claude just changed.
# Lint errors ruff can't fix are reported back to Claude (exit 2) so it fixes them.
# Skips silently for non-Python files, files outside the repo, or when .venv isn't set up.
set -uo pipefail

project="${CLAUDE_PROJECT_DIR:?}"
file=$(jq -r '.tool_input.file_path // .tool_response.filePath // empty')

[[ "$file" == *.py && -f "$file" ]] || exit 0
[[ "$file" == "$project"/* && "$file" != "$project"/.venv/* ]] || exit 0

ruff="$project/.venv/bin/ruff"
[[ -x "$ruff" ]] || exit 0

"$ruff" format --quiet "$file"
if ! out=$("$ruff" check --fix --quiet "$file" 2>&1); then
  echo "ruff found problems it could not fix in ${file#"$project"/}:" >&2
  echo "$out" >&2
  exit 2
fi
