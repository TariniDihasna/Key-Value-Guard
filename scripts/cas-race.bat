@echo off
set RUN=%RANDOM%
set DIR=D:\cas-results-%RUN%
mkdir %DIR%
for /L %%i in (1,1,10) do (
  start /b cmd /c "scripts\client.bat --client alice cas race%RUN%_%%i 0 Alice > %DIR%\a%%i.txt 2>&1"
  start /b cmd /c "scripts\client.bat --client bob cas race%RUN%_%%i 0 Bob > %DIR%\b%%i.txt 2>&1"
  timeout /t 5 /nobreak >nul
)
timeout /t 8 /nobreak >nul
echo Results are in %DIR%
echo Winners (status = OK):
type %DIR%\*.txt | find /c "status = OK"
echo Rejected (VERSION_MISMATCH):
type %DIR%\*.txt | find /c "VERSION_MISMATCH"