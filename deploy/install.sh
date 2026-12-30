#!/usr/bin/env bash
set -euo pipefail

REPO="jasadams/arcstream"
BRANCH="main"
BASE_URL="https://raw.githubusercontent.com/${REPO}/${BRANCH}"
INSTALL_DIR="arcstream"
COMPOSE_FILES=(-f docker-compose.yml -f docker-compose.koral.yml)

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

info()  { echo -e "${GREEN}[arcstream]${NC} $*"; }
warn()  { echo -e "${YELLOW}[arcstream]${NC} $*"; }
error() { echo -e "${RED}[arcstream]${NC} $*" >&2; }

check_prereqs() {
    local ok=true
    if ! command -v docker >/dev/null 2>&1; then
        error "docker not found. Install: https://docs.docker.com/get-docker/"
        ok=false
    fi
    if ! docker compose version >/dev/null 2>&1; then
        error "docker compose (v2) not found. Update Docker Desktop or install the compose plugin."
        ok=false
    fi
    if ! docker info >/dev/null 2>&1; then
        error "Docker daemon is not running. Start Docker and try again."
        ok=false
    fi
    if ! command -v curl >/dev/null 2>&1; then
        error "curl not found."
        ok=false
    fi
    if [ "$ok" = false ]; then
        exit 1
    fi
}

check_fresh_volumes() {
    local listed volumes compose_files env_file
    listed="$(docker volume ls --format '{{.Name}}')"
    volumes="$(printf '%s\n' "$listed" | grep -E "^${INSTALL_DIR}_(kascada-data|flaredb-data|koral-(identity|unified|merges|sessions|profiles)-state)$" || true)"
    if [ -n "$volumes" ]; then
        error "Existing Arcstream data volumes found:"
        while IFS= read -r volume; do
            printf '  %s\n' "$volume" >&2
        done <<< "$volumes"
        compose_files="-f docker-compose.yml"
        if [ -f "${INSTALL_DIR}/docker-compose.koral.yml" ]; then
            compose_files="${compose_files} -f docker-compose.koral.yml"
        fi
        env_file=""
        if [ -f "${INSTALL_DIR}/.env" ]; then
            env_file="--env-file .env "
        fi
        error "This stack needs fresh volumes. Reset them before running install again:"
        error "  cd ${INSTALL_DIR} && docker compose ${env_file}${compose_files} down -v"
        error "or remove the listed volumes with docker volume rm"
        return 1
    fi
}

download_files() {
    if [ -d "$INSTALL_DIR" ]; then
        info "Directory '$INSTALL_DIR' already exists, updating files..."
    else
        info "Creating $INSTALL_DIR/..."
    fi
    install -d "${INSTALL_DIR}/koral/flaredb-tables"
    local files=(
        "deploy/.env:.env"
        "deploy/docker-compose.yml:docker-compose.yml"
        "deploy/docker-compose.koral.yml:docker-compose.koral.yml"
        "deploy/gateway.conf:gateway.conf"
        "deploy/koral/identity.sql:koral/identity.sql"
        "deploy/koral/unified.sql:koral/unified.sql"
        "deploy/koral/merges.sql:koral/merges.sql"
        "deploy/koral/sessions.sql:koral/sessions.sql"
        "deploy/koral/profiles.sql:koral/profiles.sql"
        "deploy/koral/flaredb-tables/events.json:koral/flaredb-tables/events.json"
        "deploy/koral/flaredb-tables/profiles.json:koral/flaredb-tables/profiles.json"
        "deploy/koral/flaredb-tables/sessions.json:koral/flaredb-tables/sessions.json"
    )
    for entry in "${files[@]}"; do
        local src="${entry%%:*}"
        local dst="${entry##*:}"
        curl -fsSL "${BASE_URL}/${src}" -o "${INSTALL_DIR}/${dst}"
    done
    info "Downloaded ${#files[@]} files"
}

check_engine_images() {
    local koral flaredb
    koral="$(awk -F= '$1 == "KORAL_IMAGE" { sub(/^[^=]*=/, ""); print; exit }' "${INSTALL_DIR}/.env")"
    flaredb="$(awk -F= '$1 == "FLAREDB_IMAGE" { sub(/^[^=]*=/, ""); print; exit }' "${INSTALL_DIR}/.env")"
    if printf '%s' "$koral" | grep -q 'f5b2a1a3e108b48374c36b37b7a581bb9ff7ea1f89c7c8ad179c8b8e889d7e7d'; then
        error "KORAL_IMAGE is the old Koral 0.1.0 image without zstd support. Replace it in arcstream/.env with the Koral 0.2.1 digest."
        return 1
    fi
    if printf '%s' "$flaredb" | grep -q '1241786057bddb7b09d7091821a5dc924cf351c1b4546264a27a97142500cadc'; then
        error "FLAREDB_IMAGE is the old FlareDB image without zstd support. Replace it in arcstream/.env with the FLA-282 zstd digest."
        return 1
    fi
    return 0
}

start_services() {
    info "Pulling images and starting Kascada, Koral, FlareDB, the query API, dashboard, event producer and gateway..."
    (cd "${INSTALL_DIR}" && docker compose --env-file .env "${COMPOSE_FILES[@]}" up -d --remove-orphans)
}

services_running() {
    local running svc
    running="$(cd "${INSTALL_DIR}" && docker compose --env-file .env "${COMPOSE_FILES[@]}" ps --status running --services 2>/dev/null || true)"
    for svc in kascada flaredb event-producer query-api dashboard gateway \
               koral-identity koral-unified koral-merges koral-sessions koral-profiles; do
        printf '%s\n' "$running" | grep -qx "$svc" || return 1
    done
    return 0
}

data_flowing() {
    local stats
    stats="$(curl -sf -H 'Content-Type: application/json' \
        -d '{"query":"{ dashboardStats { totalEvents totalUsers } }"}' \
        http://localhost:3000/graphql 2>/dev/null || true)"
    printf '%s' "$stats" | grep -Eq '"totalEvents"[[:space:]]*:[[:space:]]*[1-9][0-9]*' || return 1
    printf '%s' "$stats" | grep -Eq '"totalUsers"[[:space:]]*:[[:space:]]*[1-9][0-9]*' || return 1
    return 0
}

wait_for_ready() {
    info "Waiting for the stack to become ready and for live data to reach the query API..."
    local timeout=600 elapsed=0
    printf "  "
    while ! curl -sf http://localhost:3000/health >/dev/null 2>&1 \
        || ! curl -sf http://localhost:3000/ >/dev/null 2>&1 \
        || ! curl -sf -H 'Content-Type: application/json' \
             -d '{"query":"{ __typename }"}' http://localhost:3000/graphql | grep -q '"data"' \
        || ! services_running \
        || ! data_flowing; do
        printf "."
        sleep 5
        elapsed=$((elapsed + 5))
        if [ $elapsed -ge $timeout ]; then
            echo ""
            warn "Timed out waiting for the dashboard, query API, all services and live data after ${timeout}s."
            warn "Services may still be starting or a pipeline job may be failing. Check status with:"
            warn "  cd arcstream && docker compose --env-file .env ${COMPOSE_FILES[*]} ps"
            warn "  cd arcstream && docker compose --env-file .env ${COMPOSE_FILES[*]} logs"
            return 1
        fi
    done
    echo ""
}

print_summary() {
    echo ""
    echo -e "${BOLD}══════════════════════════════════════════${NC}"
    echo -e "${GREEN}  Arcstream is running!${NC}"
    echo -e "${BOLD}══════════════════════════════════════════${NC}"
    echo ""
    echo "  Dashboard:          http://localhost:3000"
    echo "  GraphQL API:        http://localhost:3000/graphql"
    echo "  GraphQL Playground: http://localhost:3000/graphql/playground"
    echo ""
    echo "  Stop:    cd arcstream && docker compose --env-file .env ${COMPOSE_FILES[*]} down"
    echo "  Logs:    cd arcstream && docker compose --env-file .env ${COMPOSE_FILES[*]} logs -f"
    echo "  Reset:   cd arcstream && docker compose --env-file .env ${COMPOSE_FILES[*]} down -v"
    echo ""
}

main() {
    echo ""
    echo -e "${BOLD}Arcstream${NC} — Real-time Customer Data Platform on Kascada, Koral and FlareDB"
    echo ""
    check_prereqs
    check_fresh_volumes
    download_files
    check_engine_images
    start_services
    wait_for_ready
    print_summary
}

main "$@"
