@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  echo Project virtual environment not found. Run the verified project setup first.
  pause
  exit /b 1
)
".venv\Scripts\python.exe" -u python\dashboard_launcher.py
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" (
  echo Launcher exited with code %RC%. Check output\launcher logs.
  pause
)
exit /b %RC%
