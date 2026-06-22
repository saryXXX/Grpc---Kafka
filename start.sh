#!/usr/bin/env bash

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m' # No Color

# Print banner
echo -e "${CYAN}${BOLD}"
echo "=========================================================="
echo "    Microservices Start Script (Linux / macOS)            "
echo "=========================================================="
echo -e "${NC}"

# Helper functions
status_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

status_success() {
    echo -e "${GREEN}[✔]${NC} $1"
}

status_warning() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

status_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# 1. Check if Docker daemon is running
status_info "Checking Docker daemon status..."
if ! docker info &> /dev/null; then
    status_error "Docker daemon is not running. Please start Docker (Desktop or dockerd service) and try again."
    exit 1
fi
status_success "Docker daemon is active."

# 2. Check Docker Compose command
DOCKER_COMPOSE_CMD=""
if docker compose version &> /dev/null; then
    DOCKER_COMPOSE_CMD="docker compose"
elif command -v docker-compose &> /dev/null; then
    DOCKER_COMPOSE_CMD="docker-compose"
else
    status_error "Docker Compose is required to start Kafka. Please install Docker Compose and try again."
    exit 1
fi

# 3. Start Apache Kafka
status_info "Starting Apache Kafka (KRaft mode)..."
if ! $DOCKER_COMPOSE_CMD up -d; then
    status_error "Failed to start Kafka container via Docker Compose."
    exit 1
fi
status_success "Kafka container started."

# 4. Wait for Kafka to initialize
status_info "Waiting for Kafka event broker to initialize..."
# Print a countdown
for i in {8..1}; do
    echo -ne "  Continuing in ${i} seconds... \r"
    sleep 1
done
echo -e "  Continuing now!                                         "
status_success "Kafka initialization wait period completed."

# 5. Inform user of access URLs
echo ""
echo -e "${CYAN}${BOLD}Access Points after startup:${NC}"
echo -e "  - Developer Dashboard: ${BOLD}http://localhost:3000${NC}"
echo -e "  - REST API Gateway:    ${BOLD}http://localhost:3000/api${NC}"
echo -e "  - GraphQL Endpoint:    ${BOLD}http://localhost:3000/graphql${NC}"
echo -e "  - Kafka Broker Port:   ${BOLD}9092${NC}"
echo ""

# 6. Run microservices
status_info "Starting gateway and microservices concurrently..."
npm run dev
