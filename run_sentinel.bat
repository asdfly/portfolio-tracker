@echo off
chcp 65001 >nul

set PROJECT_DIR=%~dp0
set PYTHON="%~dp0venv313\Scripts\python.exe" -E

cd /d "%PROJECT_DIR%"

rem Log redirection is kept inside the bat to avoid Task Scheduler quirks with '>' in Action arguments
%PYTHON% scripts/run_sentinel.py %* >> "%PROJECT_DIR%logs\sentinel.log" 2>&1
set rc=%ERRORLEVEL%
echo. >> "%PROJECT_DIR%logs\sentinel.log"

if %rc% NEQ 0 (
    echo [WARN] sentinel rc=%rc% >> "%PROJECT_DIR%logs\sentinel.log"
    exit /b %rc%
) else (
    echo [OK] sentinel done >> "%PROJECT_DIR%logs\sentinel.log"
)
