@echo off
setlocal enabledelayedexpansion

echo ==========================================================
echo     Microservices Start Script (Windows)
echo ==========================================================
echo.

:: 1. Check if Docker daemon is running
echo [INFO] Checking Docker daemon status...
docker info >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Docker daemon is not running. Please start Docker Desktop and try again.
    pause
    exit /b 1
)
echo [SUCCESS] Docker daemon is active.

:: 2. Check Docker Compose command
set DOCKER_COMPOSE_CMD=
docker compose version >nul 2>nul
if %ERRORLEVEL% eq 0 (
    set DOCKER_COMPOSE_CMD=docker compose
) else (
    docker-compose --version >nul 2>nul
    if !ERRORLEVEL! eq 0 (
        set DOCKER_COMPOSE_CMD=docker-compose
    ) else (
        echo [ERROR] Docker Compose is required to start Kafka. Please install Docker Compose and try again.
        pause
        exit /b 1
    )
)

:: 3. Start Apache Kafka
echo [INFO] Starting Apache Kafka (KRaft mode)...
call !DOCKER_COMPOSE_CMD! up -d
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Failed to start Kafka container via Docker Compose.
    pause
    exit /b 1
)
echo [SUCCESS] Kafka container started.

:: 4. Wait for Kafka to initialize
echo [INFO] Waiting 8 seconds for Kafka event broker to initialize...
timeout /t 8 >nul
echo [SUCCESS] Kafka initialization wait period completed.

:: 5. Inform user of access URLs
echo.
echo Access Points after startup:
echo   - Developer Dashboard: http://localhost:3000
echo   - REST API Gateway:    http://localhost:3000/api
echo   - GraphQL Endpoint:    http://localhost:3000/graphql
echo   - Kafka Broker Port:   9092
echo.

:: 6. Run microservices
echo [INFO] Starting gateway and microservices concurrently...
call npm run dev
