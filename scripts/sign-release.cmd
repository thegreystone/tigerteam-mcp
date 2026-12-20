@echo off
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0..\mcpb\Sign-Release.ps1" %*
exit /b %ERRORLEVEL%
