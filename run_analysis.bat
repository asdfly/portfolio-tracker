@echo off
chcp 65001 >nul

set PROJECT_DIR=%~dp0
set PYTHON="%~dp0venv313\Scripts\python.exe" -E

echo ============================================
echo   Portfolio Analysis System v2.0
echo   Run time: %date% %time%
echo ============================================
echo.
echo   Stage 1: Base analysis (positions + quotes + technical indicators)
echo   Stage 2: Risk analysis (Sharpe / drawdown / VaR / Beta)
echo   Stage 3: Monitoring and alerts (anomaly detection + notification)
echo   Stage 4: Smart analysis (advice generation + report output)
echo.
echo ============================================

cd /d "%PROJECT_DIR%"

%PYTHON% run_analysis.py

if %ERRORLEVEL% NEQ 0 (
    echo.
    echo [ERROR] analysis failed, rc=%ERRORLEVEL%
    echo [%date% %time%] Check logs: logs\scheduled_run.log
    exit /b 1
) else (
    echo.
    echo [OK] analysis task completed
    echo [%date% %time%] All stages completed
)
