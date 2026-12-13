@echo off
setlocal
powershell.exe -NoLogo -NoProfile -File "%~dp0LampOS.ps1" %* -Interactive
if errorlevel 1 (
  pause
  exit /b 1
)
