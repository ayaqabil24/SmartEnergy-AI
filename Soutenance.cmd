@echo off
setlocal
set "SMARTENERGY_API_PORT=18200"
set "SMARTENERGY_DASHBOARD_PORT=18501"
set "SMARTENERGY_API_TIMEOUT_SECONDS=90"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\start-demo.ps1" -Project smartenergy-ai-depot-jury -UsePackagedArtifacts -Streaming
if errorlevel 1 (
  pause
  exit /b 1
)
start "" "http://127.0.0.1:18501/"
