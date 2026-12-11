@echo off
powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0ms-offload.ps1" %*
exit /b %ERRORLEVEL%
