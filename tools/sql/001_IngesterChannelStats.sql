/*
  OdIsiIngestService 1.13.0 - per-channel data-quality table (SOW-08 / SOW-10)

  One row per channel per quality window (default 300 s, ODISI_QUALITY_WINDOW_SECONDS).
  Observational only: raw ODiSI data is never altered.

  Idempotent: safe to run more than once.
  Rollback: DROP TABLE dbo.IngesterChannelStats;  (the service keeps running without it)
*/
USE OIL_TANK;
GO

IF OBJECT_ID(N'dbo.IngesterChannelStats', N'U') IS NULL
BEGIN
  CREATE TABLE dbo.IngesterChannelStats
  (
    Id                   BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_IngesterChannelStats PRIMARY KEY,
    WindowStartUtc       DATETIME2(3)  NOT NULL,
    WindowEndUtc         DATETIME2(3)  NOT NULL,
    Channel              INT           NOT NULL,
    PollCycles           INT           NOT NULL,  -- connect/read/disconnect cycles in the window
    PollsMissingChannel  INT           NOT NULL,  -- cycles that did not deliver this channel
    ConnectFailures      INT           NOT NULL,  -- cycles that could not reach the controller
    FramesAccepted       INT           NOT NULL,
    PartialFrames        INT           NOT NULL,  -- fewer gauges than the channel's expected count
    AllZeroFrames        INT           NOT NULL,  -- every non-null gauge exactly 0 (possible false zero)
    ExpectedGaugeCount   INT           NULL,
    MinGaugeCount        INT           NULL,
    AvgNullRatio         FLOAT         NULL,      -- nulls are normal at connectors/splices; watch for change
    MaxNullRatio         FLOAT         NULL,
    ZeroGaugesTotal      BIGINT        NOT NULL,
    MaxGapSeconds        FLOAT         NOT NULL,  -- longest time without a frame, incl. an ongoing outage
    IngesterVersion      NVARCHAR(32)  NULL,
    CreatedUtc           DATETIME2(3)  NOT NULL CONSTRAINT DF_IngesterChannelStats_CreatedUtc DEFAULT SYSUTCDATETIME()
  );

  CREATE INDEX IX_IngesterChannelStats_Window ON dbo.IngesterChannelStats (WindowStartUtc, Channel);
END
GO
