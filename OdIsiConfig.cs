namespace OdIsiIngestService;

public sealed class OdIsiConfig
{
  public string Host { get; set; } = "100.107.133.125";

  public int Port { get; set; } = 50000;

  public string SqlConnectionString { get; set; } = "";

  public int LiveWriteIntervalSeconds { get; set; } = 1;

  public int HistoryWriteIntervalSeconds { get; set; } = 60;

  public int ChannelCount { get; set; } = 4;

  public int CableLengthMeters { get; set; } = 80;

  public string LiveTableName { get; set; } = "OdIsiLiveVector";

  public string HistoryTableName { get; set; } = "OdIsiChannelHistory";

  // Local diagnostics endpoint. Bound to localhost by default so it is not
  // reachable from the network (SOW-05). Set the prefix explicitly to expose it.
  public bool DebugHttpEnabled { get; set; } = true;

  public string DebugHttpPrefix { get; set; } = "http://localhost:8081/";

  // Per-channel data-quality window written to QualityTableName (SOW-08).
  // 0 disables quality metrics.
  public int QualityWindowSeconds { get; set; } = 300;

  public string QualityTableName { get; set; } = "dbo.IngesterChannelStats";
}