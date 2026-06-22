@echo off
setlocal enabledelayedexpansion

echo ==========================================================
echo     Microservices Library Installer (Windows)
echo ==========================================================
echo.

:: 1. Check Node.js
echo [INFO] Checking Node.js installation...
where node >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Node.js is not installed. Please install Node.js v18 or later: https://nodejs.org/
    exit /b 1
)

for /f "tokens=*" %%i in ('node -v') do set NODE_VERSION=%%i
echo [SUCCESS] Node.js is installed: %NODE_VERSION%

:: 2. Check Docker
echo [INFO] Checking Docker installation...
where docker >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo [WARN] Docker is not installed. You will need Docker to run Apache Kafka. Get Docker: https://docs.docker.com/desktop/install/windows-install/
) else (
    for /f "delims=" %%i in ('docker --version') do set DOCKER_VERSION=%%i
    echo [SUCCESS] Docker is installed: !DOCKER_VERSION!
)

:: 3. Check Docker Compose
echo [INFO] Checking Docker Compose installation...
set DOCKER_COMPOSE_CMD=
docker compose version >nul 2>nul
if %ERRORLEVEL% eq 0 (
    set DOCKER_COMPOSE_CMD=docker compose
    echo [SUCCESS] Docker Compose (v2 CLI Plugin) is available.
) else (
    docker-compose --version >nul 2>nul
    if !ERRORLEVEL! eq 0 (
        set DOCKER_COMPOSE_CMD=docker-compose
        echo [SUCCESS] docker-compose (v1/v2 standalone) is available.
    ) else (
        echo [WARN] Docker Compose is not detected. You will need it to spin up Apache Kafka.
    )
)

:: 4. Install Dependencies
echo.
echo [INFO] Installing npm packages at the root workspace...
call npm install
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Failed to install npm dependencies. Please check npm logs.
    exit /b 1
)
echo [SUCCESS] Successfully installed all workspace dependencies!

:: 5. Pre-seed Databases
echo.
echo [INFO] Seeding SQLite databases...
call npm run seed
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Failed to seed databases.
    exit /b 1
)
echo [SUCCESS] Databases seeded successfully!

:: 6. Pull Kafka Docker Image
if not "!DOCKER_COMPOSE_CMD!"=="" (
    echo.
    echo [INFO] Pulling Apache Kafka Docker image...
    :: Check if Docker daemon is running
    docker info >nul 2>nul
    if %ERRORLEVEL% neq 0 (
        echo [WARN] Docker daemon is not running. Skipping pre-pull of Kafka image.
        echo [WARN] Make sure to start Docker Desktop before running the start script.
    ) else (
        call !DOCKER_COMPOSE_CMD! pull
        if !ERRORLEVEL! eq 0 (
            echo [SUCCESS] Kafka Docker image pulled successfully!
        ) else (
            echo [WARN] Failed to pull Kafka Docker image automatically. It will be pulled when you start.
        )
    )
)

echo.
echo ==========================================================
echo     Installation Completed Successfully!
echo ==========================================================
echo.
echo To start the application, run:
echo   start.bat
echo.
pause
