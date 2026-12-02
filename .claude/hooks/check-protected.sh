#!/usr/bin/env bash
# Verifies that every file listed in .claude/protected.sha256 still has its
# recorded SHA-256. Called by the Stop hook (working tree) and by the git
# pre-commit hook (--staged: the manifest and the files are read from the index,
# so what is checked is exactly what would be committed).
#
# Exit 0 when every hash matches, exit 2 with the reason on stderr otherwise.
# A missing manifest is a failure: deleting the seal must not unlock the file.
#
# Authorising a change is a human step: after approving the edit, re-stamp with
#   shasum -a 256 <path> > .claude/protected.sha256      (one line per file)
set -u
cd "${CLAUDE_PROJECT_DIR:-$(git rev-parse --show-toplevel)}" || exit 2

manifest=.claude/protected.sha256
mode=${1:-worktree}

if [ "$mode" = "--staged" ]; then
  entries=$(git show ":$manifest" 2>/dev/null)
else
  entries=$(cat "$manifest" 2>/dev/null)
fi
if [ -z "$entries" ]; then
  echo "Protected-file manifest $manifest is missing or empty." >&2
  exit 2
fi

failed=0
while read -r expected path; do
  case "$expected" in ''|\#*) continue ;; esac
  if [ "$mode" = "--staged" ]; then
    actual=$(git show ":$path" 2>/dev/null | shasum -a 256 | cut -d' ' -f1)
  else
    actual=$(shasum -a 256 "$path" 2>/dev/null | cut -d' ' -f1)
  fi
  if [ "$expected" != "$actual" ]; then
    echo "PROTECTED FILE CHANGED: $path" >&2
    failed=1
  fi
done <<EOF
$entries
EOF

if [ "$failed" -ne 0 ]; then
  {
    echo "This file must not change without the user's explicit authorisation."
    echo "Revert it (git checkout -- <path>) or ask the user. Do NOT update"
    echo "$manifest yourself: re-stamping the hash is the user's signature."
  } >&2
  exit 2
fi
exit 0
