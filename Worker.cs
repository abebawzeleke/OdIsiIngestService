using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace OdIsiIngestService
{
  public class Worker : BackgroundService
  {
    private readonly ILogger<Worker> _logger;
    private readonly OdIsiConfig _cfg;

    private readonly string _logDir = @"C:\ProgramData\OilTank";
    private readonly string _logFile;

    // ── Stats ──
    private long _bytesRead;
    private long _framesFound;
    private long _jsonParsed;
    private long _measurements;
    private long _framesSkipped;
    private DateTime _lastHeartbeatUtc = DateTime.MinValue;
    private int _diagnosticFramesLogged = 0;

    // ── Heartbeat status (snapshot of the most recent poll, written to
    //    dbo.IngesterStatus on the heartbeat cadence so /api/stream-freshness
    //    and the alert email can surface the cause when data goes stale). ──
    private int _lastChannelsOk;
    private int _lastChannelsTotal;
    private int _lastPollDurationMs;
    private string? _lastOdisiError;
    private DateTime? _lastOdisiErrorUtc;
    private string? _lastSqlError;
    private DateTime? _lastSqlErrorUtc;
    private readonly DateTime _ingesterStartedUtc = DateTime.UtcNow;
    private readonly int _ingesterPid = System.Diagnostics.Process.GetCurrentProcess().Id;

    // ── Throttle tracking ──
    private readonly ConcurrentDictionary<int, DateTime> _lastLiveWriteByChannel = new();
    private readonly ConcurrentDictionary<int, DateTime> _lastHistoryBucketByChannel = new();

    private TimeSpan LiveWriteInterval =>
        TimeSpan.FromSeconds(_cfg.LiveWriteIntervalSeconds <= 0 ? 1 : _cfg.LiveWriteIntervalSeconds);

    // ── Per-channel latest frame (writer always gets newest data) ──
    private readonly ConcurrentDictionary<int, MeasurementFrame> _latestFrameByChannel = new();

    // ── Reader-side throttle: accept at most one frame per channel per interval ──
    private readonly ConcurrentDictionary<int, DateTime> _lastAcceptedByChannel = new();

    // ── Signal channel: writer wakes up when any channel has new data ──
    private readonly Channel<int> _writerSignal = Channel.CreateBounded<int>(
        new BoundedChannelOptions(64)
        {
          FullMode = BoundedChannelFullMode.DropOldest,
          SingleReader = true,
          SingleWriter = false
        });

    // ── JSON framing state (byte buffer instead of StringBuilder to avoid LOH string allocations) ──
    private bool _inJson = false;
    private bool _inString = false;
    private bool _escape = false;
    private int _depth = 0;
    private byte[] _frameBuf = new byte[512 * 1024];
    private int _frameBufLen = 0;
    private const int MaxFrameSize = 2_000_000;

    // ── Per-channel data-quality metrics (SOW-08 / SOW-10) ──
    private ChannelQualityTracker? _quality;
    private DateTime? _lastQualityErrorLoggedUtc;

    public Worker(ILogger<Worker> logger, OdIsiConfig cfg)
    {
      _logger = logger;
      _cfg = cfg;
      _logFile = Path.Combine(_logDir, "ingest-debug.log");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
      EnsureLogFolder();

      // Hint GC to compact the LOH periodically to reclaim fragmented memory
      GCSettings.LargeObjectHeapCompactionMode = GCLargeObjectHeapCompactionMode.CompactOnce;

      LogBoth($"START build={GetType().Assembly.GetName().Version} host={_cfg.Host} port={_cfg.Port}");

      if (_cfg.QualityWindowSeconds > 0)
        _quality = new ChannelQualityTracker(_cfg.ChannelCount, DateTime.UtcNow);

      if (_cfg.DebugHttpEnabled)
        StartDebugHttpServer(stoppingToken);

      // Launch the SQL writer as a background task
      var writerTask = Task.Run(() => SqlWriterLoopAsync(stoppingToken), stoppingToken);

      // TCP reader loop — connect/read/disconnect polling approach.
      //
      // The ODiSI controller starts streaming the moment a client connects
      // and sends any command. It only supports one TCP client at a time.
      // Keeping a persistent connection causes ~1.6 GB/hr memory growth on
      // the controller regardless of how fast we drain.
      //
      // Strategy: connect → read until all channels collected → disconnect.
      // Wait for the poll interval, then repeat. Each session is short-lived
      // (~2-5 seconds), giving the controller no time to accumulate state.
      while (!stoppingToken.IsCancellationRequested)
      {
        var pollChannelsReceived = new HashSet<int>();
        var pollStartUtc = DateTime.UtcNow;
        bool connectFailed = false;

        try
        {
          using var client = new TcpClient();
          client.ReceiveBufferSize = 256 * 1024;

          using (var cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken))
          {
            cts.CancelAfter(TimeSpan.FromSeconds(10));
            await client.ConnectAsync(_cfg.Host, _cfg.Port, cts.Token);
          }

          using var net = client.GetStream();

          // Send any command to trigger data flow
          await TrySendStartCommandAsync(net, "{\"command\":\"measurements start\"}\n", stoppingToken);

          // Reset frame parser state for this fresh connection
          _inJson = false;
          _inString = false;
          _escape = false;
          _depth = 0;
          _frameBufLen = 0;

          var readBuf = new byte[65536];
          var readTimeout = TimeSpan.FromSeconds(30);

          // Read until we have all channels or timeout
          while (!stoppingToken.IsCancellationRequested
                 && pollChannelsReceived.Count < _cfg.ChannelCount
                 && DateTime.UtcNow - pollStartUtc < readTimeout)
          {
            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            readCts.CancelAfter(TimeSpan.FromSeconds(5));

            int n;
            try
            {
              n = await net.ReadAsync(readBuf.AsMemory(0, readBuf.Length), readCts.Token);
            }
            catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
            {
              // Individual read timed out — controller may be slow, keep trying
              continue;
            }

            if (n == 0) break; // connection closed

            _bytesRead += n;

            for (int i = 0; i < n; i++)
            {
              if (TryExtractJsonFrame(readBuf[i]))
              {
                _framesFound++;
                int? ch = ParseAndEnqueueFrame();
                if (ch.HasValue)
                  pollChannelsReceived.Add(ch.Value);
              }
            }
          }

          // Connection disposes here (using statement) — clean disconnect
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
        {
          connectFailed = true;
          LogBoth($"Timed out connecting to ODiSI {_cfg.Host}:{_cfg.Port} after 10s");
          _lastOdisiError = $"connect timeout to {_cfg.Host}:{_cfg.Port} after 10s";
          _lastOdisiErrorUtc = DateTime.UtcNow;
        }
        catch (OperationCanceledException)
        {
          break;
        }
        catch (Exception ex)
        {
          connectFailed = pollChannelsReceived.Count == 0;
          LogBoth("ERROR tcp reader loop: " + ex);
          _lastOdisiError = TruncateForStatus($"{ex.GetType().Name}: {ex.Message}");
          _lastOdisiErrorUtc = DateTime.UtcNow;
        }

        var elapsed = DateTime.UtcNow - pollStartUtc;
        LogBoth($"Poll cycle: {pollChannelsReceived.Count}/{_cfg.ChannelCount} channels in {elapsed.TotalMilliseconds:F0}ms");
        // Snapshot for the heartbeat row so a stale-stream alert can pinpoint cause.
        _lastChannelsOk = pollChannelsReceived.Count;
        _lastChannelsTotal = _cfg.ChannelCount;
        _lastPollDurationMs = (int)elapsed.TotalMilliseconds;
        await HeartbeatIfNeededAsync(stoppingToken);

        _quality?.RecordPoll(pollChannelsReceived, connectFailed);
        await FlushQualityIfNeededAsync(stoppingToken);

        // Sleep for the remainder of the poll interval
        var sleepTime = LiveWriteInterval - elapsed;
        if (sleepTime < TimeSpan.FromMilliseconds(500))
          sleepTime = TimeSpan.FromMilliseconds(500);

        try
        {
          await Task.Delay(sleepTime, stoppingToken);
        }
        catch
        {
          break;
        }
      }

      LogBoth("STOP — waiting for writer to finish");

      _writerSignal.Writer.TryComplete();
      try { await writerTask; } catch { }

      LogBoth("STOP complete");
    }

    // ══════════════════════════════════════════════════════════════
    //  TCP-side: parse JSON frame and store latest per channel.
    //  This NEVER touches SQL — runs entirely in the read loop.
    //
    //  Key optimization: uses Utf8JsonReader on the raw byte buffer
    //  for a cheap channel+messageType scan. Only frames that pass
    //  the reader-side throttle are fully parsed (avoiding ~1.2MB
    //  of string allocations per skipped frame).
    // ══════════════════════════════════════════════════════════════

    /// <summary>
    /// Returns the channel number if the frame was accepted, null otherwise.
    /// </summary>
    private int? ParseAndEnqueueFrame()
    {
      var bytes = _frameBuf.AsMemory(0, _frameBufLen);

      // Diagnostic logging for first 10 frames (always parse fully)
      if (_diagnosticFramesLogged < 10)
      {
        _diagnosticFramesLogged++;
        LogDiagnosticFrameFromBytes(bytes);
      }

      // ── Cheap scan: extract messageType and channel via Utf8JsonReader (zero alloc) ──
      string? messageType = null;
      int? channel = null;

      try
      {
        var reader = new Utf8JsonReader(bytes.Span);

        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
          return null;

        while (reader.Read())
        {
          if (reader.TokenType == JsonTokenType.EndObject)
            break;

          if (reader.TokenType != JsonTokenType.PropertyName)
            continue;

          bool isChannel = reader.ValueTextEquals("channel"u8);
          bool isMsgType = reader.ValueTextEquals("message type"u8) ||
                           reader.ValueTextEquals("message_type"u8) ||
                           reader.ValueTextEquals("messageType"u8);

          if (!reader.Read()) break; // advance to value

          if (isChannel && reader.TokenType == JsonTokenType.Number)
            channel = reader.GetInt32();
          else if (isMsgType && reader.TokenType == JsonTokenType.String)
            messageType = reader.GetString();
          else if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
            reader.TrySkip(); // skip nested structures without allocating

          // Once we have both, stop — avoids reading the huge "data" array
          if (channel.HasValue && messageType != null)
            break;
        }
      }
      catch
      {
        return null; // malformed JSON
      }

      Interlocked.Increment(ref _jsonParsed);

      // Filter non-measurement messages
      if (!string.IsNullOrWhiteSpace(messageType) &&
          !string.Equals(messageType, "measurement", StringComparison.OrdinalIgnoreCase))
        return null;

      if (!channel.HasValue || channel.Value < 1 || channel.Value > _cfg.ChannelCount)
        return null;

      // ── Reader-side throttle: skip if this channel was recently accepted ──
      if (!ShouldAcceptFrame(channel.Value))
      {
        Interlocked.Increment(ref _framesSkipped);
        return null;
      }

      // Only NOW do we allocate: parse full document from bytes (no string conversion)
      using var doc = JsonDocument.Parse(bytes);
      var root = doc.RootElement;

      if (!root.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Array)
        return null;

      int gaugeCount = data.GetArrayLength();
      string vectorArrayJson = data.GetRawText();

      if (_quality != null)
      {
        var (nulls, zeros) = ChannelQualityTracker.CountNullsAndZeros(data);
        _quality.RecordFrame(channel.Value, gaugeCount, nulls, zeros, DateTime.UtcNow);
      }

      Interlocked.Increment(ref _measurements);
      _lastAcceptedByChannel[channel.Value] = DateTime.UtcNow;

      _latestFrameByChannel[channel.Value] = new MeasurementFrame
      {
        Channel = channel.Value,
        GaugeCount = gaugeCount,
        DataJson = vectorArrayJson,
        ReceivedUtc = DateTime.UtcNow
      };

      _writerSignal.Writer.TryWrite(channel.Value);
      return channel.Value;
    }

    /// <summary>
    /// Reader-side throttle: accept a frame only if enough time has elapsed
    /// since the last accepted frame for this channel. Uses a slightly shorter
    /// window than the live write interval so data is ready before the writer needs it.
    /// </summary>
    private bool ShouldAcceptFrame(int channel)
    {
      if (!_lastAcceptedByChannel.TryGetValue(channel, out var last))
        return true; // never accepted — need data

      var elapsed = DateTime.UtcNow - last;
      var threshold = LiveWriteInterval - TimeSpan.FromMilliseconds(500);
      if (threshold < TimeSpan.FromMilliseconds(500))
        threshold = TimeSpan.FromMilliseconds(500);

      return elapsed >= threshold;
    }

    // ══════════════════════════════════════════════════════════════
    //  SQL Writer: runs on a separate task, never blocks TCP reads.
    //  Uses a persistent SQL connection with auto-reconnect.
    // ══════════════════════════════════════════════════════════════

    private async Task SqlWriterLoopAsync(CancellationToken ct)
    {
      LogBoth("SQL writer started");

      SqlConnection? conn = null;

      try
      {
        await foreach (var channelSignal in _writerSignal.Reader.ReadAllAsync(ct))
        {
          // Grab the latest frame for this channel
          if (!_latestFrameByChannel.TryGetValue(channelSignal, out var frame))
            continue;

          var ts = frame.ReceivedUtc;
          var channel = frame.Channel;

          bool needsLive = !_lastLiveWriteByChannel.TryGetValue(channel, out var lastLive)
                           || DateTime.UtcNow - lastLive >= LiveWriteInterval;
          bool needsHistory = !_lastHistoryBucketByChannel.TryGetValue(channel, out var lastBucket)
                              || lastBucket != GetHistoryBucketStartUtc(ts);

          if (!needsLive && !needsHistory)
            continue;

          try
          {
            // Reuse connection or reconnect
            conn = await EnsureConnectionAsync(conn, ct);

            if (needsLive)
              await UpsertLiveVectorAsync(conn, ts, channel, frame.GaugeCount, frame.DataJson, ct);

            if (needsHistory)
              await InsertChannelHistoryIfNeededAsync(conn, ts, channel, frame.GaugeCount, frame.DataJson, ct);
          }
          catch (SqlException ex)
          {
            _logger.LogError(ex, "SQL error for Channel={Channel}, will reconnect", channel);
            FileLog(ex.ToString());
            _lastSqlError = TruncateForStatus($"{ex.GetType().Name}: {ex.Message}");
            _lastSqlErrorUtc = DateTime.UtcNow;
            TryDisposeConnection(ref conn);
          }
          catch (Exception ex)
          {
            _logger.LogError(ex, "Writer error for Channel={Channel}", channel);
            FileLog(ex.ToString());
            _lastSqlError = TruncateForStatus($"{ex.GetType().Name}: {ex.Message}");
            _lastSqlErrorUtc = DateTime.UtcNow;
            TryDisposeConnection(ref conn);
          }
        }
      }
      catch (OperationCanceledException) { }
      catch (Exception ex)
      {
        LogBoth("ERROR SQL writer loop crashed: " + ex);
      }
      finally
      {
        TryDisposeConnection(ref conn);
        LogBoth("SQL writer stopped");
      }
    }

    private async Task<SqlConnection> EnsureConnectionAsync(SqlConnection? conn, CancellationToken ct)
    {
      if (conn?.State == System.Data.ConnectionState.Open)
        return conn;

      TryDisposeConnection(ref conn!);

      var newConn = new SqlConnection(_cfg.SqlConnectionString);
      await newConn.OpenAsync(ct);
      return newConn;
    }

    private void TryDisposeConnection(ref SqlConnection? conn)
    {
      try { conn?.Dispose(); } catch { }
      conn = null;
    }

    // ══════════════════════════════════════════════════════════════
    //  SQL operations (same upsert/insert logic as before)
    // ══════════════════════════════════════════════════════════════

    private async Task UpsertLiveVectorAsync(
        SqlConnection conn,
        DateTime ts,
        int channel,
        int gaugeCount,
        string json,
        CancellationToken ct)
    {
      string upsertSql = $@"
UPDATE {_cfg.LiveTableName}
   SET TimestampUtc = @ts,
       GaugeCount   = @gc,
       DataJson     = @json
 WHERE LiveKey = @lk AND Channel = @ch;

IF @@ROWCOUNT = 0
  INSERT INTO {_cfg.LiveTableName}
         (LiveKey, TimestampUtc, Channel, GaugeCount, DataJson)
  VALUES (@lk, @ts, @ch, @gc, @json);";

      try
      {
        await using var cmd = new SqlCommand(upsertSql, conn);
        cmd.CommandTimeout = 120;
        cmd.Parameters.AddWithValue("@lk", channel);
        cmd.Parameters.AddWithValue("@ts", ts);
        cmd.Parameters.AddWithValue("@ch", channel);
        cmd.Parameters.AddWithValue("@gc", gaugeCount);
        cmd.Parameters.AddWithValue("@json", json);

        await cmd.ExecuteNonQueryAsync(ct);
        _lastLiveWriteByChannel[channel] = DateTime.UtcNow;

        _logger.LogDebug("Upserted live row: Channel={Channel}, GaugeCount={GaugeCount}", channel, gaugeCount);
      }
      catch (Exception ex)
      {
        _logger.LogError(ex, "Failed to upsert live vector for Channel={Channel}", channel);
        throw; // Let writer loop handle reconnect
      }
    }

    private DateTime GetHistoryBucketStartUtc(DateTime tsUtc)
    {
      tsUtc = DateTime.SpecifyKind(tsUtc, DateTimeKind.Utc);

      int intervalSeconds = _cfg.HistoryWriteIntervalSeconds <= 0
          ? 60
          : _cfg.HistoryWriteIntervalSeconds;

      int totalSeconds = tsUtc.Hour * 3600 + tsUtc.Minute * 60 + tsUtc.Second;
      int bucketSeconds = (totalSeconds / intervalSeconds) * intervalSeconds;

      return tsUtc.Date.AddSeconds(bucketSeconds);
    }

    private async Task InsertChannelHistoryIfNeededAsync(
        SqlConnection conn,
        DateTime ts,
        int channel,
        int gaugeCount,
        string json,
        CancellationToken ct)
    {
      var bucketStart = GetHistoryBucketStartUtc(ts);

      string insertSql = $@"
IF NOT EXISTS (
    SELECT 1
    FROM {_cfg.HistoryTableName}
    WHERE BucketStartUtc = @bucketStart
      AND Channel = @ch
)
BEGIN
    INSERT INTO {_cfg.HistoryTableName}
    (BucketStartUtc, TimestampUtc, Channel, GaugeCount, DataJson, CreatedUtc)
    VALUES
    (@bucketStart, @ts, @ch, @gc, @json, @created);
END";

      try
      {
        await using var cmd = new SqlCommand(insertSql, conn);
        cmd.CommandTimeout = 120;
        cmd.Parameters.AddWithValue("@bucketStart", bucketStart);
        cmd.Parameters.AddWithValue("@ts", ts);
        cmd.Parameters.AddWithValue("@ch", channel);
        cmd.Parameters.AddWithValue("@gc", gaugeCount);
        cmd.Parameters.AddWithValue("@json", json);
        cmd.Parameters.AddWithValue("@created", DateTime.UtcNow);

        await cmd.ExecuteNonQueryAsync(ct);

        _lastHistoryBucketByChannel[channel] = bucketStart;

        _logger.LogInformation(
            "Saved history row for Channel={Channel}, BucketStart={BucketStart}",
            channel, bucketStart);
      }
      catch (Exception ex)
      {
        _logger.LogError(
            ex,
            "Failed to save history row for Channel={Channel}, BucketStart={BucketStart}",
            channel, bucketStart);
        throw; // Let writer loop handle reconnect
      }
    }

    // ══════════════════════════════════════════════════════════════
    //  JSON frame extraction — byte-based (no StringBuilder/string)
    //
    //  Accumulates raw bytes into _frameBuf. When a complete JSON
    //  object/array is detected (depth returns to 0), returns true.
    //  The caller reads the frame from _frameBuf[0.._frameBufLen].
    // ══════════════════════════════════════════════════════════════

    private bool TryExtractJsonFrame(byte b)
    {
      if (!_inJson)
      {
        if (b == (byte)'{' || b == (byte)'[')
        {
          _inJson = true;
          _depth = 1;
          _inString = false;
          _escape = false;
          _frameBufLen = 0;
          AppendToFrameBuf(b);
        }
        return false;
      }

      AppendToFrameBuf(b);

      if (_escape)
      {
        _escape = false;
        return false;
      }

      if (b == (byte)'\\')
      {
        if (_inString) _escape = true;
        return false;
      }

      if (b == (byte)'"')
      {
        _inString = !_inString;
        return false;
      }

      if (_inString) return false;

      if (b == (byte)'{' || b == (byte)'[') _depth++;
      else if (b == (byte)'}' || b == (byte)']') _depth--;

      if (_depth == 0)
      {
        _inJson = false;
        return _frameBufLen >= 2;
      }

      if (_frameBufLen > MaxFrameSize)
      {
        _inJson = false;
        _frameBufLen = 0;
      }

      return false;
    }

    private void AppendToFrameBuf(byte b)
    {
      if (_frameBufLen >= _frameBuf.Length)
      {
        // Double the buffer (rare — only for unexpectedly large frames)
        var newBuf = new byte[_frameBuf.Length * 2];
        Buffer.BlockCopy(_frameBuf, 0, newBuf, 0, _frameBufLen);
        _frameBuf = newBuf;
      }
      _frameBuf[_frameBufLen++] = b;
    }


    // ══════════════════════════════════════════════════════════════
    //  Debug HTTP server (localhost by default, see ODISI_DEBUG_HTTP_PREFIX)
    // ══════════════════════════════════════════════════════════════

    private void StartDebugHttpServer(CancellationToken ct)
    {
      var listener = new HttpListener();
      try
      {
        listener.Prefixes.Add(_cfg.DebugHttpPrefix);
        listener.Start();
        LogBoth($"Debug HTTP listening on {_cfg.DebugHttpPrefix}");
      }
      catch (Exception ex)
      {
        // A bad prefix or missing URL ACL must not stop ingestion.
        LogBoth($"Debug HTTP disabled: could not listen on {_cfg.DebugHttpPrefix}: {ex.Message}");
        return;
      }

      _ = Task.Run(async () =>
      {
        while (!ct.IsCancellationRequested)
        {
          HttpListenerContext? ctx = null;
          try
          {
            ctx = await listener.GetContextAsync();

            if (ctx.Request.Url?.AbsolutePath == "/api/odisi/live")
            {
              var rows = new List<object>();

              await using var conn = new SqlConnection(_cfg.SqlConnectionString);
              await conn.OpenAsync(ct);

              var cmd = new SqlCommand(
                  $"SELECT Channel, TimestampUtc, GaugeCount FROM {_cfg.LiveTableName} ORDER BY Channel",
                  conn);

              await using var reader = await cmd.ExecuteReaderAsync(ct);
              while (await reader.ReadAsync(ct))
              {
                rows.Add(new
                {
                  Channel = reader.GetInt32(0),
                  TimestampUtc = reader.GetDateTime(1),
                  GaugeCount = reader.GetInt32(2)
                });
              }

              var jsonResp = JsonSerializer.Serialize(rows);
              var buffer = Encoding.UTF8.GetBytes(jsonResp);

              ctx.Response.ContentType = "application/json";
              await ctx.Response.OutputStream.WriteAsync(buffer, 0, buffer.Length, ct);
              ctx.Response.Close();
            }
            else
            {
              ctx.Response.StatusCode = 404;
              ctx.Response.Close();
            }
          }
          catch (Exception ex)
          {
            _logger.LogWarning(ex, "Debug HTTP server request failed.");
            try
            {
              ctx?.Response?.Close();
            }
            catch { }
          }
        }
      }, ct);
    }

    // ══════════════════════════════════════════════════════════════
    //  Helpers
    // ══════════════════════════════════════════════════════════════

    private async Task<bool> TrySendStartCommandAsync(NetworkStream net, string commandText, CancellationToken ct)
    {
      try
      {
        var cmdBytes = Encoding.UTF8.GetBytes(commandText);
        await net.WriteAsync(cmdBytes, 0, cmdBytes.Length, ct);
        await net.FlushAsync(ct);

        LogBoth($"Sent ODiSI command: {commandText.Replace("\r", "\\r").Replace("\n", "\\n")}");
        return true;
      }
      catch (Exception ex)
      {
        _logger.LogError(ex, "Failed sending ODiSI command: {Command}", commandText);
        return false;
      }
    }

    /// <summary>
    /// Writes one row per channel to the quality table when the window closes.
    /// Like the heartbeat, a failure here must never stop ingestion.
    /// </summary>
    private async Task FlushQualityIfNeededAsync(CancellationToken ct)
    {
      if (_quality == null) return;

      var now = DateTime.UtcNow;
      if (!_quality.WindowElapsed(now, TimeSpan.FromSeconds(_cfg.QualityWindowSeconds))) return;

      var rows = _quality.CloseWindow(now);

      foreach (var r in rows)
        LogBoth($"QUALITY ch={r.Channel} frames={r.FramesAccepted} missingPolls={r.PollsMissingChannel}/{r.PollCycles} " +
                $"partial={r.PartialFrames} allZero={r.AllZeroFrames} maxNull={r.MaxNullRatio:P1} maxGap={r.MaxGapSeconds:F0}s");

      string insertSql = $@"
INSERT INTO {_cfg.QualityTableName}
  (WindowStartUtc, WindowEndUtc, Channel, PollCycles, PollsMissingChannel, ConnectFailures,
   FramesAccepted, PartialFrames, AllZeroFrames, ExpectedGaugeCount, MinGaugeCount,
   AvgNullRatio, MaxNullRatio, ZeroGaugesTotal, MaxGapSeconds, IngesterVersion)
VALUES
  (@ws, @we, @ch, @polls, @miss, @cf, @frames, @partial, @allzero, @exp, @min,
   @avgnull, @maxnull, @zeros, @gap, @ver);";

      try
      {
        await using var conn = new SqlConnection(_cfg.SqlConnectionString);
        await conn.OpenAsync(ct);
        foreach (var r in rows)
        {
          await using var cmd = new SqlCommand(insertSql, conn);
          cmd.CommandTimeout = 15;
          cmd.Parameters.AddWithValue("@ws", r.WindowStartUtc);
          cmd.Parameters.AddWithValue("@we", r.WindowEndUtc);
          cmd.Parameters.AddWithValue("@ch", r.Channel);
          cmd.Parameters.AddWithValue("@polls", r.PollCycles);
          cmd.Parameters.AddWithValue("@miss", r.PollsMissingChannel);
          cmd.Parameters.AddWithValue("@cf", r.ConnectFailures);
          cmd.Parameters.AddWithValue("@frames", r.FramesAccepted);
          cmd.Parameters.AddWithValue("@partial", r.PartialFrames);
          cmd.Parameters.AddWithValue("@allzero", r.AllZeroFrames);
          cmd.Parameters.AddWithValue("@exp", (object?)r.ExpectedGaugeCount ?? DBNull.Value);
          cmd.Parameters.AddWithValue("@min", (object?)r.MinGaugeCount ?? DBNull.Value);
          cmd.Parameters.AddWithValue("@avgnull", (object?)r.AvgNullRatio ?? DBNull.Value);
          cmd.Parameters.AddWithValue("@maxnull", (object?)r.MaxNullRatio ?? DBNull.Value);
          cmd.Parameters.AddWithValue("@zeros", r.ZeroGaugesTotal);
          cmd.Parameters.AddWithValue("@gap", r.MaxGapSeconds);
          cmd.Parameters.AddWithValue("@ver", (object?)GetType().Assembly.GetName().Version?.ToString() ?? DBNull.Value);
          await cmd.ExecuteNonQueryAsync(ct);
        }
      }
      catch (Exception ex)
      {
        // Most likely the table has not been created yet (tools/sql/001_IngesterChannelStats.sql).
        // Log at most once an hour so the file log is not flooded.
        if (_lastQualityErrorLoggedUtc == null || now - _lastQualityErrorLoggedUtc > TimeSpan.FromHours(1))
        {
          _lastQualityErrorLoggedUtc = now;
          LogBoth($"Quality metrics not saved to {_cfg.QualityTableName}: {ex.Message}");
        }
      }
    }

    private static string TruncateForStatus(string s)
        => string.IsNullOrEmpty(s) ? s : (s.Length > 480 ? s.Substring(0, 480) : s);

    private async Task HeartbeatIfNeededAsync(CancellationToken ct)
    {
      var now = DateTime.UtcNow;
      if (now - _lastHeartbeatUtc < TimeSpan.FromSeconds(10)) return;
      _lastHeartbeatUtc = now;

      LogBoth($"HB bytes={_bytesRead} frames={_framesFound} parsed={_jsonParsed} " +
              $"meas={_measurements} skipped={_framesSkipped}");

      // UPSERT the single-row status table so /api/stream-freshness can
      // surface "channels_ok / total" plus the most recent ODiSI/SQL error
      // when the stale-stream alert fires. Failure here must NOT take the
      // ingester down — wrap the whole thing in try/catch.
      try
      {
        await using var conn = new SqlConnection(_cfg.SqlConnectionString);
        await conn.OpenAsync(ct);

        const string upsertSql = @"
IF EXISTS (SELECT 1 FROM dbo.IngesterStatus WHERE Id = 1)
  UPDATE dbo.IngesterStatus SET
    HeartbeatUtc       = @hb,
    ChannelsOk         = @ok,
    ChannelsTotal      = @tot,
    LastPollDurationMs = @dur,
    LastOdisiError     = @oderr,
    LastOdisiErrorUtc  = @odts,
    LastSqlError       = @sqlerr,
    LastSqlErrorUtc    = @sqlts,
    IngesterPid        = @pid,
    IngesterVersion    = @ver,
    IngesterStartedUtc = @started,
    UpdatedUtc         = SYSUTCDATETIME()
  WHERE Id = 1;
ELSE
  INSERT INTO dbo.IngesterStatus
    (Id, HeartbeatUtc, ChannelsOk, ChannelsTotal, LastPollDurationMs,
     LastOdisiError, LastOdisiErrorUtc, LastSqlError, LastSqlErrorUtc,
     IngesterPid, IngesterVersion, IngesterStartedUtc, UpdatedUtc)
  VALUES (1, @hb, @ok, @tot, @dur, @oderr, @odts, @sqlerr, @sqlts,
          @pid, @ver, @started, SYSUTCDATETIME());";

        await using var cmd = new SqlCommand(upsertSql, conn);
        cmd.CommandTimeout = 15;
        cmd.Parameters.AddWithValue("@hb",      now);
        cmd.Parameters.AddWithValue("@ok",      _lastChannelsOk);
        cmd.Parameters.AddWithValue("@tot",     _lastChannelsTotal == 0 ? _cfg.ChannelCount : _lastChannelsTotal);
        cmd.Parameters.AddWithValue("@dur",     (object?)_lastPollDurationMs ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@oderr",   (object?)_lastOdisiError ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@odts",    (object?)_lastOdisiErrorUtc ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@sqlerr",  (object?)_lastSqlError ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@sqlts",   (object?)_lastSqlErrorUtc ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@pid",     _ingesterPid);
        cmd.Parameters.AddWithValue("@ver",     (object?)GetType().Assembly.GetName().Version?.ToString() ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@started", _ingesterStartedUtc);

        await cmd.ExecuteNonQueryAsync(ct);
      }
      catch (Exception ex)
      {
        // Capture but do NOT log every failure — if SQL is down the alert
        // will fire on data-staleness anyway, and we don't want to spam the
        // log file. Just remember the most recent failure for diagnostics.
        _lastSqlError = TruncateForStatus("heartbeat upsert: " + ex.Message);
        _lastSqlErrorUtc = DateTime.UtcNow;
      }
    }

    private void LogDiagnosticFrameFromBytes(ReadOnlyMemory<byte> bytes)
    {
      try
      {
        using var doc = JsonDocument.Parse(bytes);
        var root = doc.RootElement;

        string preview = bytes.Length > 1000
            ? Encoding.UTF8.GetString(bytes.Span[..1000])
            : Encoding.UTF8.GetString(bytes.Span);

        bool hasData = root.TryGetProperty("data", out var dbgData) && dbgData.ValueKind == JsonValueKind.Array;
        int? dbgChannel = TryGetInt(root, "channel");
        string? dbgMessageType = GetMessageType(root);

        _logger.LogWarning(
            "ODiSI diagnostic frame #{FrameNo}: messageType={MessageType}, hasData={HasData}, channel={Channel}, preview={Preview}",
            _diagnosticFramesLogged,
            dbgMessageType ?? "<none>",
            hasData,
            dbgChannel,
            preview);
      }
      catch (Exception ex)
      {
        _logger.LogWarning(ex, "Failed to log diagnostic frame #{FrameNo}", _diagnosticFramesLogged);
      }
    }

    private static string? GetMessageType(JsonElement root)
    {
      if (root.TryGetProperty("message type", out var mt1) && mt1.ValueKind == JsonValueKind.String)
        return mt1.GetString();
      if (root.TryGetProperty("message_type", out var mt2) && mt2.ValueKind == JsonValueKind.String)
        return mt2.GetString();
      if (root.TryGetProperty("messageType", out var mt3) && mt3.ValueKind == JsonValueKind.String)
        return mt3.GetString();
      return null;
    }

    private static int? TryGetInt(JsonElement root, string name)
    {
      if (root.TryGetProperty(name, out var el) && el.ValueKind == JsonValueKind.Number)
        return el.GetInt32();
      return null;
    }

    private void EnsureLogFolder()
    {
      try { Directory.CreateDirectory(_logDir); }
      catch { }
    }

    private void LogBoth(string msg)
    {
      _logger.LogInformation(msg);
      FileLog(msg);
    }

    private const long LogRotateBytes = 50L * 1024 * 1024; // 50 MB

    private void FileLog(string msg)
    {
      try
      {
        try
        {
          var fi = new FileInfo(_logFile);
          if (fi.Exists && fi.Length > LogRotateBytes)
          {
            var old = _logFile + ".old";
            if (File.Exists(old)) File.Delete(old);
            File.Move(_logFile, old);
          }
        }
        catch { /* rotation best-effort */ }

        File.AppendAllText(_logFile, $"{DateTime.UtcNow:O} {msg}{Environment.NewLine}");
      }
      catch
      {
        // never throw from logging
      }
    }

    // ══════════════════════════════════════════════════════════════
    //  Data transfer object for per-channel latest frame
    // ══════════════════════════════════════════════════════════════

    private sealed class MeasurementFrame
    {
      public int Channel;
      public int GaugeCount;
      public string DataJson = "";
      public DateTime ReceivedUtc;
    }
  }
}
