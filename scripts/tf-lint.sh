#!/bin/bash
# Static checks of the Terraform code with pinned tools, in containers:
# formatting, validation of both environments (no backend, no credentials)
# and tflint on every module and environment.
set -eu

TERRAFORM_IMAGE="hashicorp/terraform:1.17.3"
TFLINT_IMAGE="ghcr.io/terraform-linters/tflint:v0.66.0"

root="$(cd "$(dirname "$0")/.." && pwd)"
# A separate data directory: never touches the backend of a real init.
tf() { docker run --rm -e TF_IN_AUTOMATION=1 -e TF_DATA_DIR=.terraform-lint -v "$root/infra/terraform:/workspace" -w "/workspace/$1" "$TERRAFORM_IMAGE" "${@:2}"; }

# `validate` evaluates filebase64sha256() on the Lambda package: an empty
# placeholder is enough when the real one has not been built.
mkdir -p "$root/infra/terraform/build"
[ -f "$root/infra/terraform/build/worker.zip" ] || : >"$root/infra/terraform/build/worker.zip"

echo "== terraform fmt"
tf . fmt -check -recursive -diff

for environment in local aws; do
  echo "== terraform validate ($environment)"
  tf "envs/$environment" init -backend=false -input=false >/dev/null
  tf "envs/$environment" validate
done

echo "== tflint"
# GITHUB_TOKEN is passed through only when the caller has one: tflint then
# downloads its plugins with an authenticated request, which avoids the low
# anonymous rate limit of the GitHub API on shared CI runners.
docker run --rm -e GITHUB_TOKEN -v "$root/infra/terraform:/workspace" -w /workspace --entrypoint /bin/sh "$TFLINT_IMAGE" -c \
  'tflint --init --config /workspace/.tflint.hcl >/dev/null && tflint --recursive --config /workspace/.tflint.hcl && echo "tflint: no issue"'
