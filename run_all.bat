@echo off
chcp 65001 >nul
title Portfolio Analysis System v2.0

set PROJECT_DIR=%~dp0
set "PYTHON_ENV=%PROJECT_DIR%venv313\Scripts\python.exe"
set "VENV_ACTIVATE=%PROJECT_DIR%venv313\Scripts\activate.bat"
set "PYTHON=%PYTHON_ENV%"

echo.
echo ============================================
echo      Portfolio Analysis System v2.0
echo ============================================
echo.
echo  [1] Full analysis (5 stages: base+risk+monitor+smart+notify)
echo  [2] Quick analysis (stage 1 only: base holdings analysis)
echo  [3] Monitor panel (health check/alerts/statistics)
echo  [4] Dashboard (Streamlit Web UI)
echo  [5] Enhanced report (HTML report with charts)
echo  [6] Notification setup wizard (email/WeCom)
echo  [7] Historical data backfill (fill history for risk metrics)
echo  [8] Launch Dashboard with virtual environment
echo  [9] Exit
echo.
echo ============================================

set /p choice="Select (1-9): "

if "%choice%"=="1" goto full
if "%choice%"=="2" goto basic
if "%choice%"=="3" goto monitor
if "%choice%"=="4" goto dashboard
if "%choice%"=="5" goto report
if "%choice%"=="6" goto notify
if "%choice%"=="7" goto backfill
if "%choice%"=="8" goto dashboard_venv
if "%choice%"=="9" goto exit
goto :eof

:full
echo.
echo Running full 5-stage analysis...
echo [1/5] Base analysis - holdings+quotes+technical indicators
echo [2/5] Risk analysis - Sharpe+drawdown+VaR+Beta
echo [3/5] Monitoring and alerts - anomaly detection+notification
echo [4/5] Smart analysis - advice generation+report output
echo [5/5] Notification report - HTML email+WeCom
echo.
cd /d "%PROJECT_DIR%"
"%PYTHON%" run_analysis.py
echo.
pause
goto :eof

:basic
echo.
echo Running quick analysis...
cd /d "%PROJECT_DIR%"
"%PYTHON%" run_analysis.py
echo.
pause
goto :eof

:monitor
echo.
echo ============================================
echo      Monitor panel
echo ============================================
echo.
echo  [1] System health status
echo  [2] Today's alerts
echo  [3] Execution stats (7 days)
echo  [4] Trigger alert check manually
echo  [5] Back to main menu
echo.

set /p mon="Select (1-5): "

if "%mon%"=="1" (
    cd /d "%PROJECT_DIR%"
    "%PYTHON%" -c "from src.utils.monitor import Monitor; from config.settings import DATABASE_PATH; import json; m=Monitor(str(DATABASE_PATH)); print(json.dumps(m.get_health_status(), indent=2, ensure_ascii=False))"
    echo.
    pause
    goto monitor
)
if "%mon%"=="2" (
    cd /d "%PROJECT_DIR%"
    "%PYTHON%" -c "from src.utils.monitor import Monitor; from config.settings import DATABASE_PATH; [print(f'[{a.level}] {a.rule_name}: {a.message}') for a in Monitor(str(DATABASE_PATH)).get_recent_alerts(24)]"
    echo.
    pause
    goto monitor
)
if "%mon%"=="3" (
    cd /d "%PROJECT_DIR%"
    "%PYTHON%" -c "from src.utils.monitor import Monitor; from config.settings import DATABASE_PATH; import json; m=Monitor(str(DATABASE_PATH)); print(json.dumps(m.get_execution_stats(7), indent=2, ensure_ascii=False))"
    echo.
    pause
    goto monitor
)
if "%mon%"=="4" (
    cd /d "%PROJECT_DIR%"
    "%PYTHON%" run_analysis.py
    echo.
    pause
    goto monitor
)
if "%mon%"=="5" goto :eof

:dashboard
echo.
echo Starting Dashboard...
echo URL: http://localhost:8501
echo Press Ctrl+C to stop the service
echo.
cd /d "%PROJECT_DIR%"
if exist "%PYTHON%" (
    "%PYTHON%" -m streamlit run dashboard.py --server.port 8501
) else (
    echo [ERROR] Python not found: %PYTHON%
    echo Fallback to system python...
    python -m streamlit run dashboard.py --server.port 8501
)
pause
goto :eof

:dashboard_venv
echo.
if not exist "%VENV_ACTIVATE%" (
    echo [ERROR] venv not found: %VENV_ACTIVATE%
    echo Please run: python -m venv venv313
    pause
    goto :eof
)
echo Activating virtual environment...
call "%VENV_ACTIVATE%"
echo Starting Dashboard (venv313)...
echo URL: http://localhost:8501
echo Press Ctrl+C to stop the service
echo.
cd /d "%PROJECT_DIR%"
"%PYTHON%" -m streamlit run dashboard.py --server.port 8501
echo.
pause
goto :eof

:report
echo.
echo Generating enhanced HTML report...
cd /d "%PROJECT_DIR%"
"%PYTHON%" -c "from src.utils.enhanced_report import EnhancedReportBuilder; from config.settings import DATABASE_PATH; b=EnhancedReportBuilder(str(DATABASE_PATH)); h=b.build_full_report(); p=b.save_report(h); print(f'Report generated: {p}')"
echo.
pause
goto :eof

:notify
echo.
cd /d "%PROJECT_DIR%"
"%PYTHON%" scripts\setup\setup_notification.py
pause
goto :eof

:backfill
echo.
echo Running historical data backfill...
cd /d "%PROJECT_DIR%"
"%PYTHON%" scripts\run_backfill.py all
echo.
pause
goto :eof

:exit
echo.
timeout /t 1 >nul
exit
