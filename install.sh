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
echo "    Microservices Library Installer (Linux / macOS)       "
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

# 1. Check Node.js
status_info "Checking Node.js installation..."
if ! command -v node &> /dev/null; then
    status_error "Node.js is not installed. Please install Node.js v18 or later: https://nodejs.org/"
    exit 1
fi

NODE_VERSION=$(node -v)
status_success "Node.js is installed: $NODE_VERSION"

# Extract major version
NODE_MAJOR=$(echo "$NODE_VERSION" | cut -d'.' -f1 | tr -d 'v')
if [ "$NODE_MAJOR" -lt 18 ]; then
    status_warning "Node.js version is $NODE_VERSION. Version 18+ is recommended."
fi

# 2. Check Docker
status_info "Checking Docker installation..."
if ! command -v docker &> /dev/null; then
    status_warning "Docker is not installed. You will need Docker to run Apache Kafka. Get Docker: https://docs.docker.com/get-docker/"
else
    status_success "Docker is installed: $(docker --version)"
fi

# 3. Check Docker Compose
status_info "Checking Docker Compose installation..."
DOCKER_COMPOSE_CMD=""
if docker compose version &> /dev/null; then
    DOCKER_COMPOSE_CMD="docker compose"
    status_success "Docker Compose (v2 CLI Plugin) is available: $(docker compose version)"
elif command -v docker-compose &> /dev/null; then
    DOCKER_COMPOSE_CMD="docker-compose"
    status_success "docker-compose (v1/v2 standalone) is available: $(docker-compose --version)"
else
    status_warning "Docker Compose is not detected. You will need it to spin up Apache Kafka."
fi

# 4. Install Dependencies
echo ""
status_info "Installing npm packages at the root workspace..."
if npm install; then
    status_success "Successfully installed all workspace dependencies!"
else
    status_error "Failed to install npm dependencies. Please check npm logs."
    exit 1
fi

# 5. Pre-seed Databases
echo ""
status_info "Seeding SQLite databases..."
if npm run seed; then
    status_success "Databases seeded successfully!"
else
    status_error "Failed to seed databases."
    exit 1
fi

# 6. Pull Kafka Docker Image
if [ -n "$DOCKER_COMPOSE_CMD" ]; then
    echo ""
    status_info "Pulling Apache Kafka Docker image..."
    # Check if Docker daemon is running
    if ! docker info &> /dev/null; then
        status_warning "Docker daemon is not running. Skipping pre-pull of Kafka image."
        status_warning "Make sure to start Docker Desktop or the dockerd service before running the start script."
    else
        if $DOCKER_COMPOSE_CMD pull; then
            status_success "Kafka Docker image pulled successfully!"
        else
            status_warning "Failed to pull Kafka Docker image automatically. It will be pulled when you start."
        fi
    fi
fi

# Make start.sh executable just in case
chmod +x start.sh 2>/dev/null || true

echo ""
echo -e "${GREEN}${BOLD}=========================================================="
echo "    Installation Completed Successfully!                  "
echo "=========================================================="
echo -e "${NC}"
echo -e "To start the application, run:"
echo -e "  ${BOLD}./start.sh${NC}"
echo ""
