#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$ROOT_DIR"

if [[ ! -f "$ROOT_DIR/.env" ]]; then
	echo "Create $ROOT_DIR/.env first (copy from .env.example)."
	exit 1
fi

if [[ "${BOOTSTRAP_IN_DOCKER:-0}" == "1" ]]; then
	if [[ -z "${TESTING_BIND_ROOT:-}" ]]; then
		workspace_bind_source="$(docker inspect "$HOSTNAME" --format '{{range .Mounts}}{{if eq .Destination "/workspace"}}{{.Source}}{{end}}{{end}}' 2>/dev/null || true)"
		if [[ -n "$workspace_bind_source" ]]; then
			TESTING_BIND_ROOT="$workspace_bind_source/testing"
		fi
	fi
	if [[ -z "${TESTING_BIND_ROOT:-}" ]]; then
		echo "Could not determine TESTING_BIND_ROOT for nested docker compose usage." >&2
		echo "Set TESTING_BIND_ROOT to the host path of the testing directory and retry." >&2
		exit 1
	fi
	export TESTING_BIND_ROOT
else
	export TESTING_BIND_ROOT="${TESTING_BIND_ROOT:-$ROOT_DIR}"
fi

set -a
source "$ROOT_DIR/.env"
set +a

mkdir -p "$ROOT_DIR/ssh"
if [[ ! -f "$ROOT_DIR/ssh/id_ed25519" ]]; then
	ssh-keygen -q -t ed25519 -N "" -f "$ROOT_DIR/ssh/id_ed25519"
fi
if [[ -d "$ROOT_DIR/ssh/authorized_keys" ]]; then
	rm -rf "$ROOT_DIR/ssh/authorized_keys"
fi
cp "$ROOT_DIR/ssh/id_ed25519.pub" "$ROOT_DIR/ssh/authorized_keys"
chmod 600 "$ROOT_DIR/ssh/id_ed25519"
chmod 600 "$ROOT_DIR/ssh/authorized_keys"
chmod 644 "$ROOT_DIR/ssh/id_ed25519.pub"
if [[ "${BOOTSTRAP_IN_DOCKER:-0}" == "1" ]]; then
	testing_owner="$(stat -c '%u:%g' "$ROOT_DIR")"
	chown "$testing_owner" "$ROOT_DIR/ssh/id_ed25519" "$ROOT_DIR/ssh/authorized_keys" "$ROOT_DIR/ssh/id_ed25519.pub"
fi

docker compose down -v --remove-orphans

# Ensure stale/corrupt bind-mounted MariaDB files do not survive restarts.
docker run --rm -v "$TESTING_BIND_ROOT/data/source/db:/mnt" alpine:3.21 sh -lc 'rm -rf /mnt/* /mnt/.[!.]* /mnt/..?* 2>/dev/null || true'
docker run --rm -v "$TESTING_BIND_ROOT/data/target/db:/mnt" alpine:3.21 sh -lc 'rm -rf /mnt/* /mnt/.[!.]* /mnt/..?* 2>/dev/null || true'
docker run --rm -v "$TESTING_BIND_ROOT/data/source/db:/mnt" alpine:3.21 sh -lc 'chmod -R 0777 /mnt'
docker run --rm -v "$TESTING_BIND_ROOT/data/target/db:/mnt" alpine:3.21 sh -lc 'chmod -R 0777 /mnt'

# Start each bootstrap from clean customer content directories as well.
docker run --rm -v "$TESTING_BIND_ROOT/data/source/customers:/mnt" alpine:3.21 sh -lc 'rm -rf /mnt/* /mnt/.[!.]* /mnt/..?* 2>/dev/null || true'
docker run --rm -v "$TESTING_BIND_ROOT/data/target/customers:/mnt" alpine:3.21 sh -lc 'rm -rf /mnt/* /mnt/.[!.]* /mnt/..?* 2>/dev/null || true'

docker compose up -d --build --force-recreate source-db target-db source-froxlor target-froxlor
"$SCRIPT_DIR/install_wizard.sh"

# Enable features exercised by the testbed: allowed-sender aliases, DNS zones,
# and data-dump schedules.
for svc_db in source-db target-db; do
	case "$svc_db" in
		source-db) db_user="${SOURCE_DB_ROOT_USER:-root}"; db_pass="${SOURCE_DB_ROOT_PASSWORD:-source-root}"; db_name="${SOURCE_DB_NAME:-froxlor}" ;;
		target-db) db_user="${TARGET_DB_ROOT_USER:-root}"; db_pass="${TARGET_DB_ROOT_PASSWORD:-target-root}"; db_name="${TARGET_DB_NAME:-froxlor}" ;;
	esac
	docker compose exec -T "$svc_db" sh -lc "MYSQL_PWD='${db_pass}' mariadb -u'${db_user}' '${db_name}' -e \"UPDATE panel_settings SET value='1' WHERE (settinggroup='mail' AND varname='enable_allow_sender') OR (settinggroup='system' AND varname IN ('dnsenabled','exportenabled','bind_enable','leenabled')) OR (settinggroup='panel' AND varname='allow_domain_change_customer')\""
	docker compose exec -T "$svc_db" sh -lc "MYSQL_PWD='${db_pass}' mariadb -u'${db_user}' '${db_name}' -e \"UPDATE panel_settings SET value='0' WHERE settinggroup='system' AND varname='le_domain_dnscheck'\""
done

"$SCRIPT_DIR/create_api_keys.sh"

set -a
source "$ROOT_DIR/.env"
set +a

refresh_froxlor_runtime() {
	local service="$1"
	docker compose exec -T "$service" sh -lc "/var/www/html/bin/froxlor-cli froxlor:cron --force >/dev/null 2>&1 || true"
	docker compose exec -T "$service" sh -lc "service php8.2-fpm restart >/dev/null 2>&1 || true"
	docker compose exec -T "$service" sh -lc "service php8.3-fpm restart >/dev/null 2>&1 || true"
	docker compose exec -T "$service" sh -lc "service php8.4-fpm restart >/dev/null 2>&1 || true"
	docker compose exec -T "$service" sh -lc "service dovecot restart >/dev/null 2>&1 || true"
	docker compose exec -T "$service" sh -lc "service postfix restart >/dev/null 2>&1 || postfix start >/dev/null 2>&1 || true"
}

wait_api() {
	local url="$1"
	for _ in $(seq 1 60); do
		local code
		code="$(curl -s -o /dev/null -w "%{http_code}" "$url" || true)"
		if [[ "$code" != "000" ]] && [[ "$code" -lt 500 ]]; then
			return 0
		fi
		sleep 2
	done
	echo "API endpoint not ready: $url" >&2
	exit 1
}

if [[ "${BOOTSTRAP_IN_DOCKER:-0}" == "1" ]]; then
	SOURCE_API_URL="${SOURCE_API_URL/127.0.0.1/host.docker.internal}"
	TARGET_API_URL="${TARGET_API_URL/127.0.0.1/host.docker.internal}"
fi

refresh_froxlor_runtime source-froxlor
refresh_froxlor_runtime target-froxlor
wait_api "${SOURCE_API_URL}"
wait_api "${TARGET_API_URL}"

uv run --no-project --with requests "$SCRIPT_DIR/ensure_php_profiles.py" \
	--api-url "${SOURCE_API_URL}" \
	--api-key "${SOURCE_API_KEY}" \
	--api-secret "${SOURCE_API_SECRET}" \
	--profile php8.3 \
	--profile php8.4

uv run --no-project --with requests "$SCRIPT_DIR/ensure_php_profiles.py" \
	--api-url "${TARGET_API_URL}" \
	--api-key "${TARGET_API_KEY}" \
	--api-secret "${TARGET_API_SECRET}" \
	--profile php8.3 \
	--profile php8.4

# Secondary IPs on both panels so --ip-map / zone IP-rewrite is exercised.
# The :443 rows let --ip-map cover the ssl_ipandport half of domain bindings.
uv run --no-project --with requests "$SCRIPT_DIR/ensure_ip_port.py" \
	--api-url "${SOURCE_API_URL}" --api-key "${SOURCE_API_KEY}" --api-secret "${SOURCE_API_SECRET}" \
	--ip "${SOURCE_SECONDARY_IP:-10.66.77.1}" --port 80

uv run --no-project --with requests "$SCRIPT_DIR/ensure_ip_port.py" \
	--api-url "${TARGET_API_URL}" --api-key "${TARGET_API_KEY}" --api-secret "${TARGET_API_SECRET}" \
	--ip "${TARGET_SECONDARY_IP:-10.66.77.2}" --port 80

uv run --no-project --with requests "$SCRIPT_DIR/ensure_ip_port.py" \
	--api-url "${SOURCE_API_URL}" --api-key "${SOURCE_API_KEY}" --api-secret "${SOURCE_API_SECRET}" \
	--ip "${SOURCE_SECONDARY_IP:-10.66.77.1}" --port 443 --ssl

uv run --no-project --with requests "$SCRIPT_DIR/ensure_ip_port.py" \
	--api-url "${TARGET_API_URL}" --api-key "${TARGET_API_KEY}" --api-secret "${TARGET_API_SECRET}" \
	--ip "${TARGET_SECONDARY_IP:-10.66.77.2}" --port 443 --ssl

"$SCRIPT_DIR/seed_source.sh"
"$SCRIPT_DIR/verify_seed.sh"

if [[ "${BOOTSTRAP_RUN_MIGRATION_VERIFY:-1}" == "1" ]]; then
	"$SCRIPT_DIR/migrate_and_verify.sh"
fi

echo
echo "Server login info"
echo "-----------------"
source_admin_user="${SOURCE_ADMIN_USER:-admin}"
source_admin_pass="${SOURCE_ADMIN_PASSWORD:-admin123!}"
target_admin_user="${TARGET_ADMIN_USER:-admin}"
target_admin_pass="${TARGET_ADMIN_PASSWORD:-admin124!}"

echo "Source UI: http://127.0.0.1:${SOURCE_HTTP_PORT:-8081}"
echo "  Admin user (SOURCE_ADMIN_USER): ${source_admin_user}"
echo "  Admin pass (SOURCE_ADMIN_PASSWORD): ${source_admin_pass}"
echo "Target UI: http://127.0.0.1:${TARGET_HTTP_PORT:-8082}"
echo "  Admin user (TARGET_ADMIN_USER): ${target_admin_user}"
echo "  Admin pass (TARGET_ADMIN_PASSWORD): ${target_admin_pass}"
if [[ "$source_admin_pass" == "$target_admin_pass" ]]; then
	echo "WARNING: SOURCE_ADMIN_PASSWORD and TARGET_ADMIN_PASSWORD are identical in testing/.env"
fi
echo "Source SSH: 127.0.0.1:${SOURCE_SSH_PORT:-2221} (key: $ROOT_DIR/ssh/id_ed25519)"
echo "Target SSH: 127.0.0.1:${TARGET_SSH_PORT:-2222} (key: $ROOT_DIR/ssh/id_ed25519)"

echo "Full bootstrap completed"
