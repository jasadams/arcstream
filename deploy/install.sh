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
    local mem_kb
    if [ -f /proc/meminfo ]; then
        mem_kb=$(grep MemTotal /proc/meminfo | awk '{print $2}')
    elif command -v sysctl >/dev/null 2>&1; then
        mem_kb=$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1024 ))
    else
        mem_kb=0
    fi
    if [ "$mem_kb" -gt 0 ] && [ "$mem_kb" -lt 12000000 ]; then
        warn "This system has $(( mem_kb / 1024 / 1024 ))GB RAM. Arcstream recommends at least 12GB."
        warn "The stack may run slowly or fail to start with insufficient memory."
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

start_services() {
    cd "${INSTALL_DIR}"
    info "Pulling images and starting Kascada, Koral, FlareDB, the query API, dashboard, event producer and gateway..."
    docker compose --env-file .env "${COMPOSE_FILES[@]}" up -d
}

wait_for_ready() {
    info "Waiting for the stack to become ready..."
    local timeout=300 elapsed=0
    printf "  "
    while ! curl -sf http://localhost:3000/health >/dev/null 2>&1 \
        || ! curl -sf http://localhost:3000/ >/dev/null 2>&1 \
        || ! curl -sf -H 'Content-Type: application/json' \
             -d '{"query":"{ __typename }"}' http://localhost:3000/graphql | grep -q '"data"'; do
        printf "."
        sleep 5
        elapsed=$((elapsed + 5))
        if [ $elapsed -ge $timeout ]; then
            echo ""
            warn "Timed out waiting for the dashboard and query API after ${timeout}s."
            warn "Services may still be starting. Check status with:"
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
    download_files
    start_services
    wait_for_ready
    print_summary
}

main "$@"
