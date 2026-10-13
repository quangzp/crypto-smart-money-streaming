# Setup Spark dev runtime cho Windows (T2.3).
#
# Tải winutils/hadoop.dll (bắt buộc để Spark ghi local FS trên Windows) và
# delta jars vào ~/.smplatform, để chạy pytest Spark không cần mạng/Ivy.
# CI (linux) không cần script này.
#
# Chạy: powershell -File scripts/setup-spark-windows.ps1

$ErrorActionPreference = "Stop"
$root = Join-Path $env:USERPROFILE ".smplatform"

$bin = Join-Path $root "hadoop-3.3.6\bin"
New-Item -ItemType Directory -Force -Path $bin | Out-Null
foreach ($file in @("winutils.exe", "hadoop.dll")) {
    $target = Join-Path $bin $file
    if (-not (Test-Path $target)) {
        $url = "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/$file"
        Invoke-WebRequest -Uri $url -OutFile $target
        Write-Host "downloaded $file"
    } else {
        Write-Host "exists $file"
    }
}

$jars = Join-Path $root "delta-jars"
New-Item -ItemType Directory -Force -Path $jars | Out-Null
$pins = @{
    "delta-spark_2.12-3.2.1.jar" = "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar"
    "delta-storage-3.2.1.jar"    = "https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar"
}
foreach ($name in $pins.Keys) {
    $target = Join-Path $jars $name
    if (-not (Test-Path $target)) {
        Invoke-WebRequest -Uri $pins[$name] -OutFile $target
        Write-Host "downloaded $name"
    } else {
        Write-Host "exists $name"
    }
}

Write-Host ""
Write-Host "Xong. Env cần cho session shell (conftest.py tự set khi chạy pytest):"
Write-Host "  HADOOP_HOME = $root\hadoop-3.3.6"
Write-Host "  PATH       += $root\hadoop-3.3.6\bin"
Write-Host "  SPARK_DELTA_JARS = $jars"
