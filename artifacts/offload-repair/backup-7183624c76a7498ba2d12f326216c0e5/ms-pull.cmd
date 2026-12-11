@echo off
powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0ms-pull.ps1" %*
exit /b %ERRORLEVEL%
