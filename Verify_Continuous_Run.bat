@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  echo Project virtual environment not found.
  pause
  exit /b 1
)
".venv\Scripts\python.exe" -m py_compile python\launcher_support.py python\dashboard_launcher.py python\continuous_publish.py python\launcher_run_qa.py pages\2_Continuous_Live.py tests\test_launcher_support.py
if errorlevel 1 goto failed
".venv\Scripts\python.exe" -u tests\test_launcher_support.py
if errorlevel 1 goto failed
".venv\Scripts\python.exe" -u python\launcher_run_qa.py
if errorlevel 1 goto failed
echo ===== LAUNCHER AND CURRENT RUN QA: PASS =====
pause
exit /b 0
:failed
echo ===== QA FAILED - preserve the run and inspect output above =====
pause
exit /b 1
