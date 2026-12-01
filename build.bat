@echo off
setlocal
set VERSION=%1
if "%VERSION%"=="" set VERSION=0.2.0
set CGO_ENABLED=0
set "MAKENSIS=%ProgramFiles(x86)%\NSIS\makensis.exe"

if not exist release mkdir release
go build -trimpath -ldflags "-s -w" -o release\log-parity.exe .\cmd\log-parity || goto :fail
copy /y release\log-parity.exe installer\ >nul

pushd installer
"%MAKENSIS%" /DVERSION=%VERSION% log-parity.nsi || (popd & goto :fail)
popd
move /y installer\log-parity-setup.exe release\ >nul

powershell -NoProfile -Command "Get-ChildItem release -Filter *.exe | ForEach-Object { (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower() + '  ' + $_.Name } | Set-Content -Encoding ascii release\SHA256SUMS.txt"
echo.
echo Built version %VERSION%:
dir /b release
exit /b 0

:fail
echo BUILD FAILED
exit /b 1