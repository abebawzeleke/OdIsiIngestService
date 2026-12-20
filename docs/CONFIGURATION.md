# How to Change the History Save Interval

The OdIsiIngestService saves a snapshot of each channel's data to `OdIsiChannelHistory` at a configurable interval (in seconds). No code changes or rebuild required.

## Quick Method: Use the Batch File

Run `tools\Change-HistoryInterval.bat` as Administrator. It will prompt for the interval, update the config, and restart the service automatically.

## Manual Method

### 1. Open appsettings.json

Deployed service location:
```
C:\Services\OdIsiIngest\appsettings.json
```

### 2. Add or update the interval setting

Set `ODISI_HISTORY_WRITE_INTERVAL_SECONDS` to your desired value:

```json
{
  "ODISI_HOST": "100.107.133.125",
  "ODISI_PORT": "50000",
  "ODISI_HISTORY_WRITE_INTERVAL_SECONDS": "60",
  "ConnectionStrings": {
    "OilTankDb": "Server=tcp:localhost,1433;Database=OIL_TANK;Integrated Security=True;Encrypt=False;TrustServerCertificate=True;MultipleActiveResultSets=True;"
  }
}
```

Common values:
- `"30"` — every 30 seconds (11,520 rows/day)
- `"60"` — every 1 minute (5,760 rows/day)
- `"300"` — every 5 minutes (1,152 rows/day)
- `"600"` — every 10 minutes (576 rows/day)

### 3. Restart the service

```
sc stop OdIsiIngestService
sc start OdIsiIngestService
```

### 4. Verify

Check the console or Event Viewer for log entries like:
```
Saved history row for Channel=1, BucketStart=03/14/2026 18:16:00
```

The `BucketStart` timestamps should align to your chosen interval.

## All Configurable Settings

Edit `appsettings.json`, restart the service:

| Setting | Default | Description |
|---|---|---|
| `ODISI_HOST` | `100.107.133.125` | ODiSI instrument IP address |
| `ODISI_PORT` | `50000` | OMSP TCP port |
| `ODISI_LIVE_WRITE_INTERVAL_SECONDS` | `1` | How often each channel's live row is updated |
| `ODISI_HISTORY_WRITE_INTERVAL_SECONDS` | `60` | How often a history snapshot is saved per channel |
| `ODISI_CHANNEL_COUNT` | `4` | Number of active channels to accept |
| `ODISI_CABLE_LENGTH_METERS` | `80` | Fiber cable length |
| `ODISI_LIVE_TABLE_NAME` | `dbo.OdIsiLiveVector` | SQL table for live data |
| `ODISI_HISTORY_TABLE_NAME` | `dbo.OdIsiChannelHistory` | SQL table for history data |
| `ODISI_DEBUG_HTTP_ENABLED` | `true` | Turns the local diagnostics endpoint (`/api/odisi/live`) on or off |
| `ODISI_DEBUG_HTTP_PREFIX` | `http://localhost:8081/` | Address the diagnostics endpoint listens on. Localhost only by default, so it is not reachable from the network |
| `ODISI_QUALITY_WINDOW_SECONDS` | `300` | Length of each per-channel data-quality window. `0` turns quality metrics off |
| `ODISI_QUALITY_TABLE_NAME` | `dbo.IngesterChannelStats` | SQL table for data-quality metrics |

## Data-quality metrics (1.13.0)

At the end of each quality window the service writes one row per channel to `dbo.IngesterChannelStats` and a `QUALITY` line to the file log:

| Column | Meaning |
|---|---|
| `PollsMissingChannel` / `PollCycles` | Poll cycles that did not deliver the channel |
| `ConnectFailures` | Poll cycles that could not reach the controller |
| `PartialFrames` | Frames with fewer gauges than the channel's expected count |
| `AllZeroFrames` | Frames where every non-null gauge is exactly 0 (possible false zero) |
| `AvgNullRatio`, `MaxNullRatio` | Share of null gauges. Some nulls are normal at connectors and splices; a change is what matters |
| `MaxGapSeconds` | Longest time without a frame, including an outage still in progress at window end |

The metrics only observe the data. Raw rows in `OdIsiLiveVector` and `OdIsiChannelHistory` are never changed.

Create the table once before deploying 1.13.0 (the service keeps running without it and logs a reminder at most once an hour):

```
sqlcmd -S localhost -E -i tools\sql\001_IngesterChannelStats.sql
```

Example query, last 24 hours:

```sql
SELECT WindowStartUtc, Channel, FramesAccepted, PollsMissingChannel, PollCycles,
       PartialFrames, AllZeroFrames, MaxNullRatio, MaxGapSeconds
FROM dbo.IngesterChannelStats
WHERE WindowStartUtc >= DATEADD(HOUR, -24, SYSUTCDATETIME())
ORDER BY WindowStartUtc DESC, Channel;
```

## SQL scripts (`tools/sql`)

| Script | Purpose |
|---|---|
| `001_IngesterChannelStats.sql` | Creates the data-quality table |
| `010_least_privilege_ingest.sql` | Role `odisi_ingest_writer` with only the permissions the service uses, assigned to the service's Windows identity |
| `011_rollback_least_privilege_ingest.sql` | Removes that role |
| `020_history_gap_report.sql` | Read-only report: daily completeness per channel and every history gap longer than N minutes |
