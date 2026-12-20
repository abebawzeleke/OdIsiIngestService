/*
  SOW-08 - history continuity report for dbo.OdIsiChannelHistory (read-only)

  Part 1: per channel per UTC day, expected vs actual history rows and completeness.
  Part 2: every gap longer than @GapMinutes between consecutive history rows.

  Set @IntervalSeconds to ODISI_HISTORY_WRITE_INTERVAL_SECONDS (60 means 1,440 rows per channel per day).
*/
USE OIL_TANK;
GO

DECLARE @FromUtc         DATETIME2 = DATEADD(DAY, -30, SYSUTCDATETIME());
DECLARE @ToUtc           DATETIME2 = SYSUTCDATETIME();
DECLARE @IntervalSeconds INT       = 60;
DECLARE @GapMinutes      INT       = 10;
DECLARE @Channels        INT       = 4;

-- Part 1: daily completeness (days with zero rows appear with Actual = 0)
WITH Days AS (
  SELECT CAST(@FromUtc AS DATE) AS DayUtc
  UNION ALL
  SELECT DATEADD(DAY, 1, DayUtc) FROM Days WHERE DayUtc < CAST(@ToUtc AS DATE)
),
Channels AS (
  SELECT TOP (@Channels) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS Channel FROM sys.all_objects
),
Actual AS (
  SELECT CAST(BucketStartUtc AS DATE) AS DayUtc, Channel, COUNT(*) AS Rows
  FROM dbo.OdIsiChannelHistory
  WHERE BucketStartUtc >= @FromUtc AND BucketStartUtc < @ToUtc
  GROUP BY CAST(BucketStartUtc AS DATE), Channel
)
SELECT d.DayUtc, c.Channel,
       86400 / @IntervalSeconds                                        AS ExpectedRows,
       ISNULL(a.Rows, 0)                                               AS ActualRows,
       CAST(100.0 * ISNULL(a.Rows, 0) / (86400 / @IntervalSeconds) AS DECIMAL(5,1)) AS CompletenessPct
FROM Days d
CROSS JOIN Channels c
LEFT JOIN Actual a ON a.DayUtc = d.DayUtc AND a.Channel = c.Channel
ORDER BY d.DayUtc DESC, c.Channel
OPTION (MAXRECURSION 3660);

-- Part 2: gaps longer than @GapMinutes
WITH Ordered AS (
  SELECT Channel, BucketStartUtc,
         LAG(BucketStartUtc) OVER (PARTITION BY Channel ORDER BY BucketStartUtc) AS PrevBucketUtc
  FROM dbo.OdIsiChannelHistory
  WHERE BucketStartUtc >= @FromUtc AND BucketStartUtc < @ToUtc
)
SELECT Channel,
       PrevBucketUtc                                 AS GapStartUtc,
       BucketStartUtc                                AS GapEndUtc,
       DATEDIFF(MINUTE, PrevBucketUtc, BucketStartUtc) AS GapMinutes
FROM Ordered
WHERE PrevBucketUtc IS NOT NULL
  AND DATEDIFF(MINUTE, PrevBucketUtc, BucketStartUtc) > @GapMinutes
ORDER BY GapStartUtc DESC, Channel;
GO
