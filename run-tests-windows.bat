@echo off
cd /d "%~dp0backend"
call .venv\Scripts\activate.bat
pip install -r requirements-dev.txt
pytest -q
pause
