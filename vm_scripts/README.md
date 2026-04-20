# VM Scripts

PowerShell scripts intended to run on the Windows VM where the PI Extractor is installed.

## Background

The Cognite File Extractor watches a directory and uploads files to CDF whenever it detects a change. The PI Extractor writes to its daily log file continuously throughout the day — appending new lines as runs start and finish.

This creates a race condition: the File Extractor may upload the log file at the exact moment the PI Extractor is writing to it, resulting in a partial or inconsistent snapshot reaching CDF.

The solution is to introduce a **staging directory**. A copy script runs on a regular interval and copies the log files from the PI Extractor's live directory into a separate staging directory. The File Extractor watches the staging directory instead of the live one. Because the copy is a discrete, completed operation, the File Extractor always reads stable snapshots.

```
PI Extractor
  └── writes continuously to:
        C:\Cognite\PiExtractor\logs\log<YYYYMMDD>.log
                │
        copy_pi_logs.ps1  (every 10 min)
                │
                ▼
        C:\Cognite\PiExtractor\logs_snapshot\log<YYYYMMDD>.log
                │
        Cognite File Extractor
          └── uploads to CDF on change
```

---

## copy_pi_logs.ps1

Copies `log*.log` and `log*.txt` files from the PI Extractor log directory to a staging directory. Runs in an infinite loop with a configurable interval (default: 10 minutes). Uses `robocopy` for reliable incremental copies with retry logic for locked files.

### Parameters

| Parameter | Default | Description |
|---|---|---|
| `$SourceDir` | `C:\Cognite\PiExtractor\logs` | Directory where the PI Extractor writes log files |
| `$DestDir` | `C:\Cognite\PiExtractor\logs_snapshot` | Staging directory watched by the File Extractor |
| `$IntervalMin` | `10` | Copy interval in minutes |

### One-time setup

**1. Copy the script to the VM**

Place `copy_pi_logs.ps1` somewhere permanent on the VM, e.g.:

```
C:\Cognite\vm_scripts\copy_pi_logs.ps1
```

**2. Register as a startup task**

Open PowerShell as Administrator and run:

```powershell
schtasks /Create /SC ONSTART /TN "ArgusAI-LogCopy" /TR "powershell -NonInteractive -File C:\Cognite\vm_scripts\copy_pi_logs.ps1" /RU SYSTEM /F
```

This registers the script to launch automatically on every system startup under the `SYSTEM` account (no user login required). The infinite loop inside the script handles the 10-minute interval from there.

To use a different interval, append `-IntervalMin <N>` to the `/TR` value:

```powershell
schtasks /Create /SC ONSTART /TN "ArgusAI-LogCopy" /TR "powershell -NonInteractive -File C:\Cognite\vm_scripts\copy_pi_logs.ps1 -IntervalMin 5" /RU SYSTEM /F
```

**3. Update the File Extractor config**

Point the File Extractor's `file-provider.path` at the staging directory:

```yaml
file-provider:
  type: local
  path: 'C:\Cognite\PiExtractor\logs_snapshot'
```

### Task management

```powershell
schtasks /Query  /TN "ArgusAI-LogCopy" /FO LIST   # check status
schtasks /Run    /TN "ArgusAI-LogCopy"             # trigger manually
schtasks /Delete /TN "ArgusAI-LogCopy" /F          # remove
```

### Logs

`robocopy` appends its output to `$DestDir\copy_log.txt` on every run. Check this file to verify copies are completing successfully. Exit codes 0–7 are normal; 8 or above indicate errors.
