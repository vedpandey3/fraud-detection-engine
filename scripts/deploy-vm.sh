#!/usr/bin/env bash
# Provision Docker (if missing), generate .env with strong secrets (if missing),
# and deploy the full fraud-detection-engine stack on an Ubuntu/Debian Linux VM.
#
# Usage:
#   ./scripts/deploy-vm.sh                      # HTTP on port 80 (IP-based)
#   DOMAIN=fraud.example.com ./scripts/deploy-vm.sh   # Auto-HTTPS via Caddy
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DOMAIN="${DOMAIN:-}"
SEED_DEMO="${SEED_DEMO:-false}"
SWAGGER_ENABLED="${SWAGGER_ENABLED:-false}"

# 1. Install Docker Engine + Compose plugin if missing (Ubuntu/Debian)
if ! command -v docker >/dev/null 2>&1; then
    echo "Docker not found — installing Docker Engine..."
    curl -fsSL https://get.docker.com | sudo sh
    sudo usermod -aG docker "$USER" || true
fi

if ! docker compose version >/dev/null 2>&1; then
    echo "Docker Compose v2 plugin not found — installing docker-compose-plugin..."
    sudo apt-get update -y && sudo apt-get install -y docker-compose-plugin
fi

# Choose sudo prefix only if current user cannot access Docker socket yet
DOCKER_CMD="docker"
if ! docker info >/dev/null 2>&1; then
    DOCKER_CMD="sudo docker"
fi

# 2. Generate .env with random secrets on first run
if [ ! -f .env ]; then
    echo "Creating .env with generated secrets..."
    rand_hex() {
        openssl rand -hex 24 2>/dev/null || tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32
    }

    DB_PASS="$(rand_hex)"
    ADMIN_TOK="$(rand_hex)"
    GRAFANA_PASS="$(rand_hex)"

    if [ -n "$DOMAIN" ]; then
        SITE_ADDR="$DOMAIN"
        WS_ORIGINS="https://$DOMAIN"
    else
        SITE_ADDR=":80"
        PUBLIC_IP="$(curl -fsSL --max-time 3 https://checkip.amazonaws.com 2>/dev/null || echo "*")"
        WS_ORIGINS="http://$PUBLIC_IP,http://localhost,http://localhost:*"
    fi

    cat > .env <<EOF
SITE_ADDRESS=$SITE_ADDR
POSTGRES_DB=fraud
DB_USER=fraud
DB_PASSWORD=$DB_PASS
ADMIN_TOKEN=$ADMIN_TOK
GRAFANA_USER=admin
GRAFANA_PASSWORD=$GRAFANA_PASS
MONITORING_BIND=127.0.0.1
WEBSOCKET_ALLOWED_ORIGINS=$WS_ORIGINS
FRAUD_SEED_ENABLED=$SEED_DEMO
SWAGGER_ENABLED=$SWAGGER_ENABLED
FRAUD_TRACE_SAMPLE=1.0
EOF
    chmod 600 .env
    echo "Generated .env (ADMIN_TOKEN and DB/Grafana passwords saved in $ROOT_DIR/.env)."
else
    echo "Using existing .env file."
fi

# 3. Build and start the full stack
echo "Building and starting Docker Compose production stack..."
$DOCKER_CMD compose -f docker-compose.prod.yml up -d --build

# 4. Wait for the Spring Boot app healthcheck
echo "Waiting for fraud-engine healthcheck..."
for i in $(seq 1 30); do
    status="$($DOCKER_CMD inspect -f '{{.State.Health.Status}}' fraud-prod-app 2>/dev/null || echo "starting")"
    if [ "$status" = "healthy" ]; then
        break
    fi
    sleep 5
done

echo ""
$DOCKER_CMD compose -f docker-compose.prod.yml ps
echo ""
if [ -n "$DOMAIN" ]; then
    echo "Deployed! App URL: https://$DOMAIN"
    echo "Live dashboard:   https://$DOMAIN/dashboard.html"
else
    echo "Deployed! App URL: http://<YOUR_VM_IP>"
    echo "Live dashboard:   http://<YOUR_VM_IP>/dashboard.html"
fi
echo "Monitoring (bound to 127.0.0.1 on the VM — access via SSH tunnel):"
echo "  ssh -N -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 <user>@<vm-ip>"
echo "  Grafana: http://localhost:3000  |  Prometheus: http://localhost:9090"
