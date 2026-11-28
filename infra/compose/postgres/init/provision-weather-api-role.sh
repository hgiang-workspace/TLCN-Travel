#!/usr/bin/env bash
# The PostgreSQL entrypoint may source this file, so keep settings in a subshell.
(
    set +x
    set -euo pipefail

    dsn=${WEATHER_DATABASE_URL:-}
    case "$dsn" in
        postgres://*|postgresql://*) ;;
        *) exit 0 ;;
    esac

    address=${dsn#*://}
    address=${address%%\?*}
    case "${address##*@}" in
        postgres:5432/weather_streaming|postgres/weather_streaming) ;;
        *) exit 0 ;;
    esac

    credentials=${address%@*}
    encoded_password=${credentials#weather_api:}
    if [[ $credentials != weather_api:* ]] ||
        [[ ! $encoded_password =~ ^([a-zA-Z0-9._~-]|%[[:xdigit:]]{2})+$ ]] ||
        [[ ${encoded_password,,} =~ %(00|0a|0d) ]]; then
        printf '%s\n' 'Skipping weather_api provisioning: use the local DSN with a URL-encoded password.' >&2
        exit 0
    fi

    printf -v password '%b' "${encoded_password//%/\\x}"
    if [[ $password == '<url-encoded-password>' ]]; then
        printf '%s\n' 'Skipping weather_api provisioning: replace the placeholder password.' >&2
        exit 0
    fi

    psql_command=(psql -X -w -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d weather_streaming)
    export PGHOST= PGHOSTADDR=
    "${psql_command[@]}" -f /run/weather-api-role.sql
    # Let psql encrypt the password before issuing ALTER ROLE.
    printf '%s\n%s\n' "$password" "$password" |
        "${psql_command[@]}" -c '\password weather_api'
)
