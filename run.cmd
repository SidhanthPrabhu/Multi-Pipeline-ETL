@echo off
rem Windows launcher: runs run.sh inside WSL2 (Ubuntu). Double-click, or use:  run.cmd person 3
setlocal
where wsl >nul 2>nul
if errorlevel 1 (
  echo WSL is not installed. Open PowerShell as Administrator and run:  wsl --install -d Ubuntu-24.04
  echo Restart the PC, open "Ubuntu" once to create a user, then run this file again.
  pause
  exit /b 1
)
set "HERE=%~dp0."
if "%~1"=="" (
  wsl --cd "%HERE%" bash ./run.sh
) else (
  wsl --cd "%HERE%" bash ./run.sh %*
)
if errorlevel 1 pause
endlocal
