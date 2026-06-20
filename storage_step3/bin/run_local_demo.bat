@echo off
REM ============================================================
REM 本地演示运行脚本 (Windows) - 无需 Hadoop，纯本地文件系统
REM ============================================================
setlocal

set SCRIPT_DIR=%~dp0
set PROJECT_DIR=%SCRIPT_DIR%..
set OUT_DIR=%PROJECT_DIR%\out

if not exist "%OUT_DIR%" (
    echo Please run build.bat first!
    pause
    exit /b 1
)

if "%~1"=="" (
    echo Usage: run_local_demo.bat ^<inputFile^> [outputDir]
    echo Example: run_local_demo.bat ..\module2-kafka-consumer\output\aggregation_result.csv
    echo Example: run_local_demo.bat D:\data\step2_output.csv .\my_output
    pause
    exit /b 1
)

set INPUT=%~1
if "%~2"=="" (
    set OUTPUT=.\output_local
) else (
    set OUTPUT=%~2
)

echo ========== Module 3: Local Storage Demo ==========
echo Input  : %INPUT%
echo Output : %OUTPUT%

java -cp "%OUT_DIR%" com.college.experiment.storage.LocalStorageDemo "%INPUT%" "%OUTPUT%"

echo.
echo Done! Check output in: %OUTPUT%
pause
