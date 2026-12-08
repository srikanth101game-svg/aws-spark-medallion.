# Windows PowerShell version of scripts/deploy_to_s3.sh.
# Packages the code and uploads everything EMR needs to the artifacts bucket.
#   usage (from the project folder):
#     powershell -ExecutionPolicy Bypass -File .\scripts\deploy_to_s3.ps1 -ArtifactsBucket shopstream-artifacts-dev-123456789012
param(
    [Parameter(Mandatory = $true)][string]$ArtifactsBucket
)
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"   # makes Invoke-WebRequest much faster
Set-Location (Join-Path $PSScriptRoot "..")

# Keep in sync with airflow/dags/shopstream_medallion_emr.py and deploy_to_s3.sh.
$SparkSnowflakeVersion = "3.2.3-spark_3.5"
$SnowflakeJdbcVersion = "4.0.2"

function Invoke-Aws {
    # Run an aws CLI command and stop if it fails (PowerShell does not do that for .exe files by itself).
    & aws @args
    if ($LASTEXITCODE -ne 0) { throw "aws $($args -join ' ') failed with exit code $LASTEXITCODE" }
}

$Code = "s3://$ArtifactsBucket/code/current"
$Build = "build"
if (Test-Path $Build) { Remove-Item -Recurse -Force $Build }
New-Item -ItemType Directory -Path "$Build\jars" | Out-Null

# --py-files zip with the medallion package at the zip root. tar.exe ships with Windows 10/11 and,
# unlike Compress-Archive on Windows PowerShell 5.1, writes forward slashes that Linux/Python expect.
tar.exe -a -c -f "$Build/medallion.zip" --exclude=__pycache__ -C src medallion
if ($LASTEXITCODE -ne 0) { throw "zip failed" }

Invoke-Aws s3 cp "$Build/medallion.zip"   "$Code/medallion.zip"
Invoke-Aws s3 cp "jobs/main.py"           "$Code/main.py"
Invoke-Aws s3 cp "conf/pipeline.yaml"     "$Code/pipeline.yaml"

# The bootstrap script runs on Linux: make sure it has LF line endings even if Git converted it to CRLF.
$bootstrap = (Get-Content "infra/emr_bootstrap.sh" -Raw) -replace "`r`n", "`n"
[System.IO.File]::WriteAllText((Join-Path (Get-Location) "$Build/emr_bootstrap.sh"), $bootstrap)
Invoke-Aws s3 cp "$Build/emr_bootstrap.sh" "$Code/emr_bootstrap.sh"

$Maven = "https://repo1.maven.org/maven2/net/snowflake"
$jars = @(
    @{ Name = "spark-snowflake_2.12-$SparkSnowflakeVersion.jar"; Url = "$Maven/spark-snowflake_2.12/$SparkSnowflakeVersion/spark-snowflake_2.12-$SparkSnowflakeVersion.jar" },
    @{ Name = "snowflake-jdbc-$SnowflakeJdbcVersion.jar";        Url = "$Maven/snowflake-jdbc/$SnowflakeJdbcVersion/snowflake-jdbc-$SnowflakeJdbcVersion.jar" }
)
foreach ($jar in $jars) {
    Write-Host "Downloading $($jar.Name) ..."
    Invoke-WebRequest -Uri $jar.Url -OutFile "$Build\jars\$($jar.Name)" -UseBasicParsing
}
Invoke-Aws s3 cp --recursive "$Build/jars" "s3://$ArtifactsBucket/jars/"

Write-Host "Deployed to $Code"
