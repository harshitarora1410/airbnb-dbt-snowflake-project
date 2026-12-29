@echo off
setlocal EnableExtensions

set "PROJECT_ROOT=%~dp0"
if "%PROJECT_ROOT:~-1%"=="\" set "PROJECT_ROOT=%PROJECT_ROOT:~0,-1%"

set "VENV_PYTHON="
if exist "%PROJECT_ROOT%\.venv\Scripts\python.exe" set "VENV_PYTHON=%PROJECT_ROOT%\.venv\Scripts\python.exe"
if not defined VENV_PYTHON if exist "%PROJECT_ROOT%\venv\Scripts\python.exe" set "VENV_PYTHON=%PROJECT_ROOT%\venv\Scripts\python.exe"
if not defined VENV_PYTHON if exist "%PROJECT_ROOT%\.env\Scripts\python.exe" set "VENV_PYTHON=%PROJECT_ROOT%\.env\Scripts\python.exe"

echo ============================================
echo   Airbnb dbt Pipeline Launcher
echo ============================================
echo Project root: %PROJECT_ROOT%

if not defined VENV_PYTHON (
    echo [ERROR] No virtual environment Python interpreter was found.
    echo Checked:
    echo   %PROJECT_ROOT%\.venv\Scripts\python.exe
    echo   %PROJECT_ROOT%\venv\Scripts\python.exe
    echo   %PROJECT_ROOT%\.env\Scripts\python.exe
    echo Create/install the environment first, for example: uv sync
    set "EXIT_CODE=1"
    goto :done
)

echo Using Python: %VENV_PYTHON%

"%VENV_PYTHON%" -c "import dbt" >nul 2>nul
if errorlevel 1 (
    echo [ERROR] dbt is not installed in the selected environment.
    echo Install project dependencies first, for example: uv sync
    set "EXIT_CODE=1"
    goto :done
)

if not exist "%PROJECT_ROOT%\aws_dbt_snowflake_project\dbt_project.yml" (
    echo [ERROR] dbt_project.yml was not found at:
    echo   %PROJECT_ROOT%\aws_dbt_snowflake_project\dbt_project.yml
    set "EXIT_CODE=1"
    goto :done
)

echo Running pipeline...
echo.
"%VENV_PYTHON%" "%PROJECT_ROOT%\aws_dbt_snowflake_project\automation\pipeline.py" %*
set "EXIT_CODE=%ERRORLEVEL%"

echo.
if "%EXIT_CODE%"=="0" (
    echo [SUCCESS] Pipeline finished successfully.
) else (
    echo [FAILED] Pipeline failed with exit code %EXIT_CODE%.
)

:done
echo.
echo Press any key to close this window...
pause >nul
exit /b %EXIT_CODE%
