@echo off
cd /d "%~dp0"
python -m pip install --quiet requests PyQt6 PyQt6-WebEngine
python quantlens_windows.py %*
pause
