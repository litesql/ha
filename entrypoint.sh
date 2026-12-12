#!/bin/sh

set -e

if [ -n "${HA_ARGS}" ]; then
	# shellcheck disable=SC2086
	exec /app/ha ${HA_ARGS} "$@"
fi

exec /app/ha "$@"
