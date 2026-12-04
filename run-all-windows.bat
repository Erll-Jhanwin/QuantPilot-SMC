@echo off
start "QuantPilot Backend" cmd /k call "%~dp0run-backend-windows.bat"
start "QuantPilot Frontend" cmd /k call "%~dp0run-frontend-windows.bat"
