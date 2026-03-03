@echo off
title Project Antigravity - Paper Trading
color 0A

echo ============================================================
echo   PROJECT ANTIGRAVITY - PAPER TRADING LAUNCHER
echo   %date% %time%
echo ============================================================
echo.

cd /d "%~dp0"

echo [1/3] Loading environment...
if not exist ".env" (
    echo ERROR: .env file not found! Create it with your API keys.
    pause
    exit /b 1
)

echo [2/3] Creating data directory if needed...
if not exist "data" mkdir data

echo [3/3] Starting Antigravity...
echo.
echo ============================================================
echo   REMINDER: Log into Zerodha before 8:45 AM
echo   Run: python scripts/kite_login.py (in another terminal)
echo ============================================================
echo.

python main.py

echo.
echo ============================================================
echo   Antigravity has stopped. Press any key to exit.
echo ============================================================
pause
