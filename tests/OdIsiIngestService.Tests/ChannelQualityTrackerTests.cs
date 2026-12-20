using System.Text.Json;
using OdIsiIngestService;
using Xunit;

public class ChannelQualityTrackerTests
{
  private static readonly DateTime T0 = new(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc);

  [Fact]
  public void CountsNullsAndZeros()
  {
    using var doc = JsonDocument.Parse("[0.5, null, 0, 0.0, null, -1.2]");
    var (nulls, zeros) = ChannelQualityTracker.CountNullsAndZeros(doc.RootElement);
    Assert.Equal(2, nulls);
    Assert.Equal(2, zeros);
  }

  [Fact]
  public void ShorterFrameCountsAsPartial()
  {
    var t = new ChannelQualityTracker(4, T0);
    t.RecordFrame(1, 100, 0, 0, T0.AddSeconds(3));
    t.RecordFrame(1, 90, 0, 0, T0.AddSeconds(6));

    var row = t.CloseWindow(T0.AddSeconds(10)).Single(r => r.Channel == 1);
    Assert.Equal(2, row.FramesAccepted);
    Assert.Equal(1, row.PartialFrames);
    Assert.Equal(100, row.ExpectedGaugeCount);
    Assert.Equal(90, row.MinGaugeCount);
  }

  [Fact]
  public void MissingChannelIsCountedPerPoll()
  {
    var t = new ChannelQualityTracker(4, T0);
    t.RecordPoll(new[] { 1, 2, 3 }, connectFailed: false);
    t.RecordPoll(Array.Empty<int>(), connectFailed: true);

    var rows = t.CloseWindow(T0.AddMinutes(5));
    Assert.All(rows, r => Assert.Equal(2, r.PollCycles));
    Assert.All(rows, r => Assert.Equal(1, r.ConnectFailures));
    Assert.Equal(1, rows.Single(r => r.Channel == 1).PollsMissingChannel);
    Assert.Equal(2, rows.Single(r => r.Channel == 4).PollsMissingChannel);
  }

  [Fact]
  public void OngoingOutageShowsAsGapEvenWithoutFrames()
  {
    var t = new ChannelQualityTracker(1, T0);
    t.RecordFrame(1, 10, 0, 0, T0.AddSeconds(5));
    t.CloseWindow(T0.AddMinutes(5));

    // No frames in the second window: gap runs from the last frame to window end.
    var row = t.CloseWindow(T0.AddMinutes(10)).Single();
    Assert.Equal(0, row.FramesAccepted);
    Assert.Null(row.AvgNullRatio);
    Assert.Equal(595, row.MaxGapSeconds, 3);
  }

  [Fact]
  public void AllZeroFrameIsFlaggedButAllNullFrameIsNot()
  {
    var t = new ChannelQualityTracker(1, T0);
    t.RecordFrame(1, 10, nullCount: 2, zeroCount: 8, T0.AddSeconds(1));   // every valid gauge is 0
    t.RecordFrame(1, 10, nullCount: 10, zeroCount: 0, T0.AddSeconds(2));  // no valid gauges at all

    var row = t.CloseWindow(T0.AddSeconds(3)).Single();
    Assert.Equal(1, row.AllZeroFrames);
    Assert.Equal(1.0, row.MaxNullRatio);
    Assert.Equal(0.6, row.AvgNullRatio!.Value, 3);
  }

  [Fact]
  public void WindowResetsAfterClose()
  {
    var t = new ChannelQualityTracker(2, T0);
    t.RecordFrame(2, 10, 1, 0, T0.AddSeconds(1));
    t.RecordPoll(new[] { 2 }, false);
    t.CloseWindow(T0.AddMinutes(5));

    Assert.Equal(T0.AddMinutes(5), t.WindowStartUtc);
    var row = t.CloseWindow(T0.AddMinutes(6)).Single(r => r.Channel == 2);
    Assert.Equal(0, row.FramesAccepted);
    Assert.Equal(0, row.PollCycles);
  }
}
