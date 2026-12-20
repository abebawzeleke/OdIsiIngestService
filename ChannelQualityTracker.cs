using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;

namespace OdIsiIngestService;

/// <summary>
/// Accumulates per-channel data-quality and continuity metrics over a fixed
/// window (SOW-08 / SOW-10). The tracker only observes frames; it never
/// changes, drops or back-fills raw data. One instance is owned by the TCP
/// reader loop, so it is not thread-safe by design.
/// </summary>
public sealed class ChannelQualityTracker
{
  private readonly int _channelCount;
  private readonly Dictionary<int, ChannelWindow> _windows = new();
  private readonly Dictionary<int, DateTime> _lastFrameUtc = new();
  private readonly Dictionary<int, int> _expectedGauges = new();

  private int _pollCycles;
  private int _connectFailures;

  public ChannelQualityTracker(int channelCount, DateTime nowUtc)
  {
    _channelCount = channelCount;
    WindowStartUtc = nowUtc;
    ResetWindows();
  }

  public DateTime WindowStartUtc { get; private set; }

  /// <summary>Records an accepted measurement frame for a channel.</summary>
  public void RecordFrame(int channel, int gaugeCount, int nullCount, int zeroCount, DateTime receivedUtc)
  {
    if (!_windows.TryGetValue(channel, out var w)) return;

    // Expected gauge count = largest count seen on this channel since start.
    // A frame shorter than that is a partial frame.
    if (!_expectedGauges.TryGetValue(channel, out var expected) || gaugeCount > expected)
    {
      expected = gaugeCount;
      _expectedGauges[channel] = expected;
    }

    w.FramesAccepted++;
    if (gaugeCount < expected) w.PartialFrames++;
    w.MinGaugeCount = Math.Min(w.MinGaugeCount, gaugeCount);

    double nullRatio = gaugeCount == 0 ? 1.0 : (double)nullCount / gaugeCount;
    w.NullRatioSum += nullRatio;
    w.MaxNullRatio = Math.Max(w.MaxNullRatio, nullRatio);
    w.ZeroGaugesTotal += zeroCount;
    if (gaugeCount - nullCount > 0 && zeroCount == gaugeCount - nullCount) w.AllZeroFrames++;

    if (_lastFrameUtc.TryGetValue(channel, out var last))
      w.MaxGapSeconds = Math.Max(w.MaxGapSeconds, (receivedUtc - last).TotalSeconds);
    _lastFrameUtc[channel] = receivedUtc;
  }

  /// <summary>Records the end of one poll cycle and which channels it delivered.</summary>
  public void RecordPoll(IReadOnlyCollection<int> channelsReceived, bool connectFailed)
  {
    _pollCycles++;
    if (connectFailed) _connectFailures++;
    foreach (var (ch, w) in _windows)
      if (!channelsReceived.Contains(ch)) w.PollsMissingChannel++;
  }

  public bool WindowElapsed(DateTime nowUtc, TimeSpan window) => nowUtc - WindowStartUtc >= window;

  /// <summary>
  /// Returns one row per channel for the window that just closed and starts a new one.
  /// The gap since a channel's last frame counts toward the closing window, so an
  /// ongoing outage shows up even when no frames arrive.
  /// </summary>
  public IReadOnlyList<ChannelQualityRow> CloseWindow(DateTime nowUtc)
  {
    var rows = new List<ChannelQualityRow>(_windows.Count);
    foreach (var (ch, w) in _windows.OrderBy(kv => kv.Key))
    {
      double openGap = _lastFrameUtc.TryGetValue(ch, out var last)
          ? (nowUtc - last).TotalSeconds
          : (nowUtc - WindowStartUtc).TotalSeconds;

      rows.Add(new ChannelQualityRow
      {
        WindowStartUtc = WindowStartUtc,
        WindowEndUtc = nowUtc,
        Channel = ch,
        PollCycles = _pollCycles,
        PollsMissingChannel = w.PollsMissingChannel,
        ConnectFailures = _connectFailures,
        FramesAccepted = w.FramesAccepted,
        PartialFrames = w.PartialFrames,
        AllZeroFrames = w.AllZeroFrames,
        ExpectedGaugeCount = _expectedGauges.TryGetValue(ch, out var e) ? e : (int?)null,
        MinGaugeCount = w.FramesAccepted > 0 ? w.MinGaugeCount : (int?)null,
        AvgNullRatio = w.FramesAccepted > 0 ? w.NullRatioSum / w.FramesAccepted : (double?)null,
        MaxNullRatio = w.FramesAccepted > 0 ? w.MaxNullRatio : (double?)null,
        ZeroGaugesTotal = w.ZeroGaugesTotal,
        MaxGapSeconds = Math.Max(w.MaxGapSeconds, openGap),
      });
    }

    WindowStartUtc = nowUtc;
    _pollCycles = 0;
    _connectFailures = 0;
    ResetWindows();
    return rows;
  }

  /// <summary>
  /// Counts null and exact-zero gauges in an ODiSI "data" array.
  /// Nulls are normal at connector/splice points; the ratio is what matters.
  /// </summary>
  public static (int nulls, int zeros) CountNullsAndZeros(JsonElement data)
  {
    int nulls = 0, zeros = 0;
    foreach (var v in data.EnumerateArray())
    {
      if (v.ValueKind == JsonValueKind.Null) nulls++;
      else if (v.ValueKind == JsonValueKind.Number && v.TryGetDouble(out var d) && d == 0.0) zeros++;
    }
    return (nulls, zeros);
  }

  private void ResetWindows()
  {
    _windows.Clear();
    for (int ch = 1; ch <= _channelCount; ch++)
      _windows[ch] = new ChannelWindow();
  }

  private sealed class ChannelWindow
  {
    public int FramesAccepted;
    public int PartialFrames;
    public int AllZeroFrames;
    public int PollsMissingChannel;
    public int MinGaugeCount = int.MaxValue;
    public double NullRatioSum;
    public double MaxNullRatio;
    public long ZeroGaugesTotal;
    public double MaxGapSeconds;
  }
}

public sealed class ChannelQualityRow
{
  public DateTime WindowStartUtc { get; init; }
  public DateTime WindowEndUtc { get; init; }
  public int Channel { get; init; }
  public int PollCycles { get; init; }
  public int PollsMissingChannel { get; init; }
  public int ConnectFailures { get; init; }
  public int FramesAccepted { get; init; }
  public int PartialFrames { get; init; }
  public int AllZeroFrames { get; init; }
  public int? ExpectedGaugeCount { get; init; }
  public int? MinGaugeCount { get; init; }
  public double? AvgNullRatio { get; init; }
  public double? MaxNullRatio { get; init; }
  public long ZeroGaugesTotal { get; init; }
  public double MaxGapSeconds { get; init; }
}
