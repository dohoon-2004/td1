# cd to project root
Set-Location (Split-Path -Parent $MyInvocation.MyCommand.Path)

# Force UTF-8 BOM for main.cpp to avoid MSVC C4819 on CP949 consoles
$utf8bom = New-Object System.Text.UTF8Encoding($true)
[System.IO.File]::WriteAllText("main.cpp", [System.IO.File]::ReadAllText("main.cpp"), $utf8bom)

$vcpkgToolchain = (Resolve-Path "..\vcpkg\scripts\buildsystems\vcpkg.cmake").Path

# Use a unique build directory to avoid confusion
$buildDir = "build_0202"
Remove-Item -Recurse -Force $buildDir -ErrorAction SilentlyContinue

cmake -S . -B $buildDir -G "Visual Studio 17 2022" -A x64 `
  -DCMAKE_TOOLCHAIN_FILE="$vcpkgToolchain" `
  -DVCPKG_TARGET_TRIPLET=x64-windows

cmake --build $buildDir --config Release

# Run
$exe = Join-Path $buildDir "Release\orderbook_cpp.exe"
if(!(Test-Path $exe)) { throw "EXE not found: $exe" }

& $exe .\config.json
