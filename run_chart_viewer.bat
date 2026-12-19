@echo off
setlocal EnableExtensions
title Chart Viewer Launcher
cd /d "%~dp0"

set "APP=chart_viewer_all.py"
if not exist "%APP%" (
    echo ERROR: %APP% was not found next to this file.
    echo Put both files in the same folder and run again.
    goto fail
)

set "VENV=.venv"
set "VPY=.venv\Scripts\python.exe"
set "THEME=--theme.base light --theme.primaryColor #2563eb --theme.backgroundColor #eef2f8 --theme.secondaryBackgroundColor #ffffff --theme.textColor #0f172a"
set "LIBS=numpy pandas requests yfinance beautifulsoup4 matplotlib scikit-learn streamlit plotly arabic-reshaper python-bidi tzdata lxml openpyxl"

rem --- Step 1: create the virtual environment (or rebuild a broken one)
if exist "%VPY%" "%VPY%" -c "import sys" >nul 2>&1 && goto libs

set "PY="
where py >nul 2>&1 && py -3 -c "import sys" >nul 2>&1 && set "PY=py -3"
if not defined PY python -c "import sys" >nul 2>&1 && set "PY=python"
if not defined PY (
    echo ERROR: Python 3 was not found.
    echo Install it from https://www.python.org and tick "Add Python to PATH".
    goto fail
)

echo Creating the virtual environment in %VENV% ...
if exist "%VENV%" rmdir /s /q "%VENV%"
%PY% -m venv "%VENV%"
if errorlevel 1 (
    echo ERROR: the virtual environment could not be created.
    goto fail
)

:libs
rem --- Step 2: install the libraries only if any of them is missing
"%VPY%" -c "import numpy, pandas, requests, yfinance, bs4, matplotlib, sklearn, streamlit, plotly, arabic_reshaper, bidi, tzdata, lxml, openpyxl" >nul 2>&1
if not errorlevel 1 goto menu
call :install
if errorlevel 1 goto fail

:menu
cls
echo ==============================================
echo             CHART VIEWER LAUNCHER
echo ==============================================
echo   1. Desktop interface  (Tkinter)
echo   2. Web interface      (Streamlit, in browser)
echo   3. Both interfaces
echo   4. Background updater only
echo   5. Update the required libraries
echo   0. Exit
echo ==============================================
set "CHOICE="
set /p "CHOICE=Type a number and press Enter: "
if "%CHOICE%"=="1" goto desktop
if "%CHOICE%"=="2" goto web
if "%CHOICE%"=="3" goto both
if "%CHOICE%"=="4" goto updater
if "%CHOICE%"=="5" goto reinstall
if "%CHOICE%"=="0" exit /b 0
goto menu

:desktop
echo Starting the desktop interface ...
%VPY% "%APP%"
if errorlevel 1 goto crashed
goto menu

:web
echo Starting the web interface. Close this window or press Ctrl+C to stop it.
%VPY% -m streamlit run "%APP%" --browser.gatherUsageStats false %THEME%
if errorlevel 1 goto crashed
goto menu

:both
echo Starting the web interface in a second window ...
start "Chart Viewer Web" cmd /k %VPY% -m streamlit run "%APP%" --browser.gatherUsageStats false %THEME%
echo Starting the desktop interface ...
%VPY% "%APP%"
if errorlevel 1 goto crashed
goto menu

:updater
echo Updater is running. Press Ctrl+C to stop it.
%VPY% "%APP%" --updater
if errorlevel 1 goto crashed
goto menu

:reinstall
call :install
pause
goto menu

:install
echo Installing required libraries, please wait. The first time takes several minutes ...
"%VPY%" -m pip install --upgrade pip
"%VPY%" -m pip install --upgrade %LIBS%
if errorlevel 1 (
    echo ERROR: installation failed. Check your internet connection and run again.
    exit /b 1
)
exit /b 0

:crashed
echo.
echo The program stopped with an error. Read the message above.
pause
goto menu

:fail
echo.
pause
exit /b 1
