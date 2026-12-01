@echo off
chcp 65001 >nul
cd /d "%~dp0"

rem ========================================================================
rem Scheduled task wrapper - calls run_analysis.bat and appends output to scheduled_run.log
rem
rem Note: Original Stage 0 inline backup block (backup_YYYYMMDD.db) has been retired.
rem       DB backup is merged into run_analysis.py main flow, implemented by scripts/backup_db.py
rem       (SQLite online backup API + 7-day retention), single backup implementation project-wide.
rem ========================================================================

if not exist logs mkdir logs

rem Enable etf_price_history gap auto-repair (#140 closure): the 15:30 main analysis runs
rem em/tx incremental backfill for error-level gaps; since 2026-11-13 a fresh sina fallback
rem (price_history.repair_from_sina, qfq same-source only, never unadjusted fetch_etf_ohlcv_sina)
rem is also attempted for single-day trading-day gaps (warning level), reducing dependency
rem on the next-day 07:20 inspection single point.
set ETF_GAP_AUTOREPAIR=1

call "%~dp0run_analysis.bat" >> logs\scheduled_run.log 2>&1
rem Capture the closing analysis return code immediately to avoid being overwritten
set analysis_rc=%ERRORLEVEL%

rem Push daily report email after closing analysis (HTML attachment, no confirmation; script skips if SMTP disabled)
call "%~dp0send_report_email.bat" >> logs\scheduled_run.log 2>&1

rem Post-run sentinel: independently check whether today's run_report is missing
rem (hard death / process killed window), alert via existing email channel and record.
rem Alert/record only, does not affect the final exit code.
call "%~dp0run_sentinel.bat" >> logs\sentinel.log 2>&1

rem Consume the mail retry queue headlessly (stdlib script, no agent session involved).
rem Keeps retry delivery working even when the WorkBuddy automation queue is stalled.
call "C:\Users\HUAWEI\.workbuddy\mail_retry_queue\run_queue_consumer.bat" >> logs\queue_consumer.log 2>&1

rem Final exit code reflects closing analysis success (email/sentinel steps still run,
rem their return codes are not captured)
exit /b %analysis_rc%
