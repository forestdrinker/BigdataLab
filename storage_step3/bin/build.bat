@echo off
REM ============================================================
REM Module 3 编译脚本 (Windows)
REM ============================================================
REM 使用方法：
REM   build.bat
REM ============================================================

setlocal enabledelayedexpansion

set SCRIPT_DIR=%~dp0
set PROJECT_DIR=%SCRIPT_DIR%..
set SRC_DIR=%PROJECT_DIR%\src
set OUT_DIR=%PROJECT_DIR%\out

echo ========== Module 3: Compile Result Storage ==========
echo Source dir : %SRC_DIR%
echo Output dir : %OUT_DIR%

REM 清理旧的编译结果
if exist "%OUT_DIR%" rmdir /s /q "%OUT_DIR%"
mkdir "%OUT_DIR%"

echo [INFO] Compiling Java sources...

REM 收集所有 Java 源文件
set CLASSPATH=
for /r "%SRC_DIR%" %%f in (*.java) do (
    set CLASSPATH=!CLASSPATH! "%%f"
)

REM 编译
javac -encoding UTF-8 -source 1.7 -target 1.7 -d "%OUT_DIR%" %CLASSPATH%

if %ERRORLEVEL% neq 0 (
    echo [ERROR] Compilation failed!
    pause
    exit /b 1
)

echo.
echo ========== Compilation Complete ==========
echo.
echo Compiled classes:
dir /s /b "%OUT_DIR%\*.class"
echo.
echo Available entry points:
echo   1. LocalStorageDemo (local test, no Hadoop required^)
echo   2. ResultStorageJob  (HDFS storage^)
echo   3. HBaseStorageJob   (HBase storage, needs HBase cluster^)
echo.
echo Run commands:
echo   bin\run_local_demo.bat ^<inputFile^>
echo   bin\run_hdfs_storage.bat ^<inputFile^> ^<hdfsBaseDir^>
echo.
pause
