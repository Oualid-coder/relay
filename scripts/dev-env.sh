#!/bin/sh
# Creates the local-only development secrets under var/ (ignored by git).
# Values are random; existing ones are kept, missing ones are added.
set -eu

mkdir -p var/keycloak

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

# Keycloak: bootstrap admin password and one TEST client secret per tenant
# of the test realm. The realm file imported at startup is rendered from the
# template with these random secrets, so no credential is ever committed.
ensure var/keycloak.env KC_BOOTSTRAP_ADMIN_PASSWORD 16
realm="$(cat deploy/keycloak/relay-realm.template.json)"
for tenant in ALPHA BRAVO CHARLIE DELTA ECHO; do
  ensure var/keycloak.env "TEST_SECRET_TENANT_$tenant" 24
  secret="$(grep "^TEST_SECRET_TENANT_$tenant=" var/keycloak.env | cut -d= -f2)"
  realm="$(printf '%s' "$realm" | sed "s/__TEST_SECRET_TENANT_${tenant}__/$secret/")"
done
printf '%s\n' "$realm" >var/keycloak/relay-realm.json
