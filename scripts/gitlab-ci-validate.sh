#!/bin/sh
# Validates .gitlab-ci.yml without a GitLab account: gitlab-ci-local (pinned,
# in a pinned Node container) parses the file, checks it against GitLab's
# JSON schema and expands it. No job is run.
set -eu

NODE_IMAGE="node:24.23.0-alpine3.24"
GITLAB_CI_LOCAL_VERSION="4.77.1"

root="$(cd "$(dirname "$0")/.." && pwd)"

docker run --rm -v "$root:/repo:ro" -w /tmp "$NODE_IMAGE" sh -c '
  set -eu
  apk add --no-cache git >/dev/null
  npm install --ignore-scripts --no-audit --no-fund --silent "gitlab-ci-local@'"$GITLAB_CI_LOCAL_VERSION"'"
  cp -r /repo /work && cd /work
  /tmp/node_modules/.bin/gitlab-ci-local --list 2>/dev/null
  /tmp/node_modules/.bin/gitlab-ci-local --preview >/dev/null 2>&1
  echo ".gitlab-ci.yml: valid"
'
