# Release and rollback: OdIsiIngestService

The service runs as the Windows service `OdIsiIngestService` on Axon4D-VM, from `C:\Services\OdIsiIngest`.

## Branch to deployment

1. Work on a branch named `phase2/<topic>` or `fix/<topic>`. Never commit directly to `main`.
2. Open a pull request to `main`. CI ("Build and test (Release)") must pass, and a code owner must approve.
3. Bump `<Version>` in `OdIsiIngestService.csproj` in the same pull request if the change will be deployed.
4. Merge. The push to `main` runs CI again and keeps a release package as a build artifact named
   `OdIsiIngestService-<version>-<commit>`, with `BUILD-INFO.txt` holding the commit and run link.
5. Deploy that package to the VM (below). Record the version, commit and date in the deployment log
   (SOW-19 release notes).

## Deploy

On Axon4D-VM, in an administrator PowerShell:

```powershell
$ver = "1.13.0"                              # version being replaced, from the running exe
Stop-Service OdIsiIngestService -Force
Copy-Item C:\Services\OdIsiIngest "C:\Services\OdIsiIngest.bak-$ver" -Recurse
# copy the new package's files over C:\Services\OdIsiIngest, keeping appsettings.json
Start-Service OdIsiIngestService
Get-Service OdIsiIngestService
```

Check after deploy:

- The service is `Running` and stays running for 10 minutes.
- `dbo.IngesterStatus` gets a fresh row each poll cycle.
- `dbo.IngesterChannelStats` gets one row per channel every 5 minutes.

Run any SQL script listed in the pull request (`tools/sql/`) before starting the new version.

## Rollback

Use this if the service will not start, or the checks above fail.

```powershell
$ver = "1.13.0"                              # version to go back to
Stop-Service OdIsiIngestService -Force
Remove-Item C:\Services\OdIsiIngest -Recurse -Force
Copy-Item "C:\Services\OdIsiIngest.bak-$ver" C:\Services\OdIsiIngest -Recurse
Start-Service OdIsiIngestService
```

If no backup folder exists, download the earlier release package from the CI run of that version's
merge commit and copy it in the same way.

A SQL script with a rollback partner (for example `010` and `011`) is undone with the partner script.
Tables added by a release (for example `001_IngesterChannelStats.sql`) can stay: older versions ignore them.

## Emergency bypass

If production is down and CI or review cannot run in time, a repository admin may push a fix to `main`
(admins are not forced through the branch rule). Within one working day, open a pull request that
describes the change and links the commit, and record the bypass in the decision log (SOW-20).
