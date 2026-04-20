<#
.SYNOPSIS
    Continuously copies PI Extractor log files to a staging directory.

.DESCRIPTION
    Runs an infinite loop that copies log files matching log*.log and log*.txt
    from the source directory to the staging directory at a configurable interval.
    Intended to be registered as a startup task (ONSTART) via Task Scheduler so
    that the File Extractor always reads from stable snapshots rather than files
    that may be actively written to by the PI Extractor.

    Register as a startup task (run once as Administrator):

        schtasks /Create /SC ONSTART /TN "ArgusAI-LogCopy" `
            /TR "powershell -NonInteractive -File C:\Cognite\vm_scripts\copy_pi_logs.ps1" `
            /RU SYSTEM /F

    To customise the interval, append -IntervalMin <N> to the /TR value, e.g.:

        /TR "powershell -NonInteractive -File C:\Cognite\vm_scripts\copy_pi_logs.ps1 -IntervalMin 5"

.PARAMETER SourceDir
    Directory where the PI Extractor writes daily log files.
    Default: C:\Cognite\PiExtractor\logs

.PARAMETER DestDir
    Staging directory that the Cognite File Extractor watches.
    Default: C:\Cognite\PiExtractor\logs_snapshot

.PARAMETER IntervalMin
    How often (in minutes) to copy files.
    Default: 10
#>
param(
    [string] $SourceDir   = "C:\Cognite\PiExtractor\logs",
    [string] $DestDir     = "C:\Cognite\PiExtractor\logs_snapshot",
    [int]    $IntervalMin = 10
)

if (-not (Test-Path $DestDir)) {
    New-Item -ItemType Directory -Path $DestDir | Out-Null
    Write-Host "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') Created staging directory: $DestDir"
}

Write-Host "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') ArgusAI log copy starting — source: $SourceDir, dest: $DestDir, interval: ${IntervalMin}m"

while ($true) {
    $timestamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
    Write-Host "$timestamp Copying log files..."

    robocopy $SourceDir $DestDir "log*.log" "log*.txt" /Z /R:1 /W:1 /NP /LOG+:"$DestDir\copy_log.txt"

    $exitCode = $LASTEXITCODE
    if ($exitCode -ge 8) {
        Write-Host "$timestamp WARNING: robocopy exited with code $exitCode (some files may not have been copied)"
    }

    Write-Host "$timestamp Copy complete. Next run in ${IntervalMin} minute(s)."
    Start-Sleep -Seconds ($IntervalMin * 60)
}
