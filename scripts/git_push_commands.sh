#!/usr/bin/env bash
set -euo pipefail

# Usage:
#   ./scripts/git_push_commands.sh https://github.com/<your-user>/<your-repo>.git

REMOTE_URL="${1:-}"

if [[ -z "${REMOTE_URL}" ]]; then
  echo "Pass your Git remote URL. Example:"
  echo "./scripts/git_push_commands.sh https://github.com/<your-user>/<your-repo>.git"
  exit 1
fi

git init
git add .
git commit -m "Complete Strawberry BI platform case study"
git branch -M main
git remote remove origin 2>/dev/null || true
git remote add origin "${REMOTE_URL}"
git push -u origin main
