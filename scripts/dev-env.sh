#!/bin/sh
# Creates the local-only development secrets under var/ (ignored by git).
# Values are random; existing ones are kept, missing ones are added.
set -eu

mkdir -p var

ensure() { # file, variable, bytes
  touch "$1"
  if ! grep -q "^$2=" "$1"; then
    printf '%s=%s\n' "$2" "$(openssl rand -hex "$3")" >>"$1"
    echo "generated $2 in $1"
  fi
}

# HMAC key for OTP codes (API).
ensure var/dev.env OTP_HASH_KEY 32
# Root credentials of the local S3 emulator holding the Terraform state.
ensure var/s3.env S3_ROOT_ACCESS_KEY 8
ensure var/s3.env S3_ROOT_SECRET_KEY 20
