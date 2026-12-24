@echo off
cd /d "%~dp0"
python -m pip install --quiet requests
python quantlens_windows.py %*
pause
