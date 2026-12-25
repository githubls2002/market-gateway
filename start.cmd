@echo off
setlocal
cd /d "%~dp0" || exit /b 1
set "PATH=%USERPROFILE%\.cargo\bin;%PATH%"
cargo run --release --locked --quiet -- %*
if errorlevel 1 (
    echo Gateway startup failed. Check the output above.
    pause
    exit /b 1
)
