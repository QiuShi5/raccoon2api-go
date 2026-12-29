#!/bin/sh
set -eu
umask 077
set -C
api="$(openssl rand -hex 32)"
admin="$(openssl rand -hex 24)"
printf 'RACCOON_API_KEY=sk-%s\nRACCOON_ADMIN_PASSWORD=%s\n' "$api" "$admin" > "${1:-.env}"
