@echo off
title BLE Meter Watch
cd /d "%~dp0"
echo Starting BLE meter watch...
python -u meter_watch.py
echo.
echo Python exited with code %errorlevel%
pause
