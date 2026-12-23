@echo off
cd /d "%~dp0"
rem where.exe still works when PATH has a stray quote; plain "python" does not
set "PY="
for /f "delims=" %%P in ('where python 2^>nul') do if not defined PY set "PY=%%P"
if not defined PY (echo Python 3 not found & pause & exit /b 1)
"%PY%" server.py start %*
if errorlevel 1 pause
