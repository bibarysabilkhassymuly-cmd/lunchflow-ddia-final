@echo off
cd /d "%~dp0"
docker compose up --build -d
if errorlevel 1 exit /b 1
echo.
echo LunchFlow services are starting. Check status with: docker compose ps
pause
