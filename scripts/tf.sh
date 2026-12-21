#!/bin/sh
# Runs the pinned Terraform in a container attached to the compose network.
#   scripts/tf.sh <environment> <terraform arguments...>
# The state lives in the local S3 emulator, whose random credentials are read
# from var/s3.env and passed through the environment (never on the command
# line).
set -eu

TERRAFORM_IMAGE="hashicorp/terraform:1.17.3"
environment="$1"
shift

root="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck disable=SC1091
. "$root/var/s3.env"
export AWS_ACCESS_KEY_ID="$S3_ROOT_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$S3_ROOT_SECRET_KEY"

exec docker run --rm -i \
  --network relay_default \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  -e TF_IN_AUTOMATION=1 \
  -v "$root/infra/terraform:/workspace" \
  -w "/workspace/envs/$environment" \
  "$TERRAFORM_IMAGE" "$@"
