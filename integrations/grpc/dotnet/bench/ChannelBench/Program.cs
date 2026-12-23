// channel-bench for .NET: the peer of integrations/grpc/go/cmd/channel-bench.
// It speaks the same wire (/dmesh.ChannelBench/Echo, a 64-byte raw request
// echoed unchanged, bytes 0-7 the little-endian sequence number and 8-15 the
// worker ID), takes the same flags and prints the same JSON lines. The server
// is ASP.NET Core gRPC on Kestrel, the client Grpc.Net.Client; both run over
// DPUMesh or, with -tcp host:port, kernel TCP. -start-file is not supported.
using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Dpumesh.Grpc;
using Grpc.AspNetCore.Server.Model;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection.Extensions;

try
{
    var flags = ParseFlags(args);
    var tcp = flags.GetValueOrDefault("tcp", "");
    var mode = flags.GetValueOrDefault("mode", "client");
    return mode switch
    {
        "server" => await RunServerAsync(tcp),
        "client" => await new Client(Config.Parse(flags, tcp)).RunAsync(),
        _ => throw new ArgumentException($"unknown mode {mode}"),
    };
}
catch (Exception error) when (error is ArgumentException or FormatException)
{
    Console.Error.WriteLine(error.Message);
    return 2;
}

// Accepts -name value, -name=value and the -- forms, as Go's flag package does.
static Dictionary<string, string> ParseFlags(string[] args)
{
    var flags = new Dictionary<string, string>();
    for (var i = 0; i < args.Length; i++)
    {
        if (!args[i].StartsWith('-')) throw new ArgumentException($"unexpected argument {args[i]}");
        var flag = args[i].TrimStart('-');
        var equals = flag.IndexOf('=');
        if (equals >= 0) flags[flag[..equals]] = flag[(equals + 1)..];
        else if (i + 1 < args.Length) flags[flag] = args[++i];
        else throw new ArgumentException($"flag -{flag} needs a value");
    }
    return flags;
}

static async Task<int> RunServerAsync(string tcp)
{
    var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = [] });
    builder.Logging.ClearProviders();
    builder.Services.AddGrpc();
    builder.Services.TryAddEnumerable(
        ServiceDescriptor.Singleton<IServiceMethodProvider<EchoService>, EchoMethodProvider>());
    if (tcp == "") builder.Services.AddDpumeshTransport();
    builder.WebHost.ConfigureKestrel(options =>
    {
        if (tcp == "") options.ListenDpumesh();
        else options.Listen(IPEndPoint.Parse(tcp), listen => listen.Protocols = HttpProtocols.Http2);
    });
    var app = builder.Build();
    app.MapGrpcService<EchoService>();
    await app.StartAsync();
    var service = tcp == "" ? Environment.GetEnvironmentVariable("DPUMESH_SERVICE") : tcp;
    Console.Error.WriteLine($"CHANNEL_BENCH_SERVER_READY service={service}");
    // SIGTERM and SIGINT stop the host gracefully; the DPUMesh runtime closes
    // on process exit.
    await app.WaitForShutdownAsync();
    Console.Error.WriteLine("CHANNEL_BENCH_SERVER_CLOSED");
    return 0;
}

sealed class EchoService
{
    public const int PayloadBytes = 64;

    private static readonly Marshaller<byte[]> s_raw = Marshallers.Create<byte[]>(bytes => bytes, bytes => bytes);

    public static readonly Method<byte[], byte[]> Echo =
        new(MethodType.Unary, "dmesh.ChannelBench", "Echo", s_raw, s_raw);
}

sealed class EchoMethodProvider : IServiceMethodProvider<EchoService>
{
    public void OnServiceMethodDiscovery(ServiceMethodProviderContext<EchoService> context) =>
        context.AddUnaryMethod(EchoService.Echo, [], (_, request, _) => Task.FromResult(request));
}

// The client's flags.
sealed record Config(
    int Connections, int Concurrency, TimeSpan Warmup, TimeSpan Duration, TimeSpan RpcTimeout,
    string Tcp, string Target)
{
    public static Config Parse(Dictionary<string, string> flags, string tcp)
    {
        var ip = Environment.GetEnvironmentVariable("DPUMESH_SERVICE_IP");
        var port = Environment.GetEnvironmentVariable("DPUMESH_SERVICE_PORT");
        var config = new Config(
            int.Parse(flags.GetValueOrDefault("connections", "1"), CultureInfo.InvariantCulture),
            int.Parse(flags.GetValueOrDefault("concurrency", "64"), CultureInfo.InvariantCulture),
            ParseDuration(flags.GetValueOrDefault("warmup", "3s")),
            ParseDuration(flags.GetValueOrDefault("duration", "10s")),
            ParseDuration(flags.GetValueOrDefault("rpc-timeout", "5s")),
            tcp,
            tcp != "" ? $"http://{tcp}" : $"http://{ip}:{port}");
        if ((tcp == "" && (string.IsNullOrEmpty(ip) || string.IsNullOrEmpty(port)))
            || config.Connections is < 1 or > 4
            || config.Concurrency < config.Connections
            || config.Duration <= TimeSpan.Zero)
        {
            throw new ArgumentException("set DPUMESH_SERVICE_IP/PORT for the client, connections 1..4, "
                + "concurrency >= connections, and valid durations");
        }
        return config;
    }

    public int[] LoopsPerConnection() => Enumerable.Range(0, Connections)
        .Select(i => Concurrency / Connections + (i < Concurrency % Connections ? 1 : 0)).ToArray();

    // Go time.ParseDuration for one number and one unit of ns, us, ms, s, m or h.
    private static TimeSpan ParseDuration(string text)
    {
        var unit = text.TrimStart("0123456789.".ToCharArray());
        var value = double.Parse(text[..^unit.Length], CultureInfo.InvariantCulture);
        return unit switch
        {
            "ns" => TimeSpan.FromTicks((long)(value / 100)),
            "us" => TimeSpan.FromMicroseconds(value),
            "ms" => TimeSpan.FromMilliseconds(value),
            "s" => TimeSpan.FromSeconds(value),
            "m" => TimeSpan.FromMinutes(value),
            "h" => TimeSpan.FromHours(value),
            _ => throw new ArgumentException($"invalid duration {text}"),
        };
    }
}

// The measurement window, in Stopwatch timestamps.
readonly record struct Window(long Start, long End)
{
    public double Seconds => (double)(End - Start) / Stopwatch.Frequency;

    public bool Contains(long timestamp) => timestamp >= Start && timestamp < End;
}

// A channel on its own HTTP/2 connection, and how often it dialed.
sealed class Connection : IDisposable
{
    private readonly GrpcChannel _channel;
    private readonly CallInvoker _invoker;
    private readonly TimeSpan _rpcTimeout;
    private long _dials;

    public Connection(Config config)
    {
        _rpcTimeout = config.RpcTimeout;
        var handler = config.Tcp == "" ? DpumeshHttpHandler.Create() : new SocketsHttpHandler();
        var connect = handler.ConnectCallback ?? ConnectTcpAsync;
        handler.ConnectCallback = (context, cancellationToken) =>
        {
            Interlocked.Increment(ref _dials);
            return connect(context, cancellationToken);
        };
        _channel = GrpcChannel.ForAddress(config.Target, new GrpcChannelOptions { HttpHandler = handler });
        _invoker = _channel.CreateCallInvoker();
    }

    public long Dials => Volatile.Read(ref _dials);

    public async Task EchoAsync(byte[] payload, CancellationToken cancellationToken)
    {
        var options = new CallOptions(deadline: DateTime.UtcNow + _rpcTimeout, cancellationToken: cancellationToken);
        var reply = await _invoker.AsyncUnaryCall(EchoService.Echo, null, options, payload).ConfigureAwait(false);
        if (!reply.AsSpan().SequenceEqual(payload))
        {
            throw new InvalidDataException($"payload mismatch: {payload.Length} bytes sent, {reply.Length} received");
        }
    }

    public void Dispose() => _channel.Dispose();

    private static async ValueTask<Stream> ConnectTcpAsync(
        SocketsHttpConnectionContext context, CancellationToken cancellationToken)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            await socket.ConnectAsync(context.DnsEndPoint, cancellationToken).ConfigureAwait(false);
            return new NetworkStream(socket, ownsSocket: true);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }
}

// One closed RPC loop.
sealed class RpcLoop(int id, Connection connection)
{
    public List<long> Latencies { get; } = new(16384);
    public long Completed { get; private set; }
    public string? Error { get; private set; }

    // Runs until the window ends. The first failure cancels every loop.
    public async Task RunAsync(Window window, CancellationTokenSource cancellation)
    {
        var payload = Payload.Create(id);
        BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(8), (ulong)id);
        for (ulong sequence = 1; !cancellation.IsCancellationRequested; sequence++)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(payload, sequence);
            var issued = Stopwatch.GetTimestamp();
            if (issued >= window.End) return;
            try
            {
                await connection.EchoAsync(payload, cancellation.Token).ConfigureAwait(false);
                if (connection.Dials != 1)
                {
                    throw new InvalidOperationException($"unexpected reconnect: {connection.Dials} dial attempts");
                }
            }
            catch (Exception error)
            {
                Error = $"worker {id} request {sequence}: {error.Message}";
                cancellation.Cancel();
                return;
            }
            var completed = Stopwatch.GetTimestamp();
            Completed++;
            if (window.Contains(completed)) Latencies.Add(completed - issued);
        }
    }
}

static class Payload
{
    public static byte[] Create(int index)
    {
        var payload = new byte[EchoService.PayloadBytes];
        Array.Fill(payload, (byte)(index + 1));
        return payload;
    }
}

sealed class Client(Config config)
{
    private readonly List<Connection> _connections = [];
    private readonly List<RpcLoop> _loops = [];
    private readonly List<string> _errors = [];
    private long _rpcErrors;
    private Window _window;
    private double _cpuPercent;
    private double _cpuSampleSeconds;

    // Prints the result line; returns the exit status.
    public async Task<int> RunAsync()
    {
        await ConnectAsync();
        if (_errors.Count == 0) await RunLoadAsync();
        foreach (var error in _loops.Select(loop => loop.Error).OfType<string>())
        {
            _rpcErrors++;
            _errors.Add(error);
        }
        foreach (var connection in _connections)
        {
            connection.Dispose();
            if (connection.Dials != 1) _errors.Add($"expected one dial per connection, got {connection.Dials}");
        }
        PrintResult();
        return _errors.Count == 0 ? 0 : 1;
    }

    // Opens each connection with one RPC, before the load.
    private async Task ConnectAsync()
    {
        for (var i = 0; i < config.Connections && _errors.Count == 0; i++)
        {
            var connection = new Connection(config);
            _connections.Add(connection);
            try
            {
                await connection.EchoAsync(Payload.Create(i), CancellationToken.None);
            }
            catch (Exception error)
            {
                _rpcErrors++;
                _errors.Add($"connection {i + 1} preflight: {error.Message}");
            }
        }
    }

    private async Task RunLoadAsync()
    {
        var loopsPerConnection = config.LoopsPerConnection();
        Console.Error.WriteLine($"PREFLIGHT_OK connections={config.Connections} "
            + $"concurrency=[{string.Join(' ', loopsPerConnection)}] payload={EchoService.PayloadBytes}B");
        foreach (var (connection, count) in _connections.Zip(loopsPerConnection))
        {
            for (var i = 0; i < count; i++) _loops.Add(new RpcLoop(_loops.Count, connection));
        }
        var start = Stopwatch.GetTimestamp() + (long)(config.Warmup.TotalSeconds * Stopwatch.Frequency);
        _window = new Window(start, start + (long)(config.Duration.TotalSeconds * Stopwatch.Frequency));
        using var cancellation = new CancellationTokenSource();
        var running = _loops.Select(loop => Task.Run(() => loop.RunAsync(_window, cancellation))).ToList();
        await SampleCpuAsync();
        await Task.WhenAll(running);
    }

    // Marks the window's start and end on stdout, for a harness to take its own
    // samples, and records this process's CPU use between them.
    private async Task SampleCpuAsync()
    {
        await DelayUntilAsync(_window.Start);
        var startCpu = Environment.CpuUsage.TotalTime;
        var startedAt = Stopwatch.GetTimestamp();
        PrintMarker("measure_start", _window.Start);
        await DelayUntilAsync(_window.End);
        _cpuSampleSeconds = Stopwatch.GetElapsedTime(startedAt).TotalSeconds;
        _cpuPercent = 100 * (Environment.CpuUsage.TotalTime - startCpu).TotalSeconds / _cpuSampleSeconds;
        PrintMarker("measure_end", _window.End);
    }

    private static Task DelayUntilAsync(long timestamp)
    {
        var left = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), timestamp);
        return left > TimeSpan.Zero ? Task.Delay(left) : Task.CompletedTask;
    }

    private void PrintResult()
    {
        var latencies = _loops.SelectMany(loop => loop.Latencies).Order().ToList();
        if (_errors.Count == 0 && latencies.Count == 0)
        {
            _errors.Add("no successful RPC completions in measurement window");
        }
        var dials = _connections.Select(connection => connection.Dials).ToArray();
        var result = new Dictionary<string, object>
        {
            ["event"] = "result",
            ["ok"] = _errors.Count == 0,
            ["connections"] = config.Connections,
            ["concurrency"] = config.Concurrency,
            ["concurrency_per_conn"] = config.LoopsPerConnection(),
            ["payload_bytes"] = EchoService.PayloadBytes,
            ["warmup_seconds"] = config.Warmup.TotalSeconds,
            ["duration_seconds"] = config.Duration.TotalSeconds,
            ["elapsed_secs"] = _window.Seconds,
            ["client_process_cpu_pct"] = _cpuPercent,
            ["client_cpu_sample_seconds"] = _cpuSampleSeconds,
            ["measurement_start"] = WallTime(_window.Start),
            ["measurement_end"] = WallTime(_window.End),
            ["completed"] = latencies.Count,
            ["total_completed_including_warmup_and_drain"] = _loops.Sum(loop => loop.Completed),
            ["rpc_errors"] = _rpcErrors,
            ["native_dials"] = dials,
            ["reconnects"] = dials.Sum(count => Math.Max(0, count - 1)),
            ["qps"] = _window.Seconds > 0 ? latencies.Count / _window.Seconds : 0,
            ["latency_mean_us"] = latencies.Count == 0 ? 0 : Microseconds(latencies.Average()),
            ["latency_p50_us"] = Percentile(latencies, 0.5),
            ["latency_p99_us"] = Percentile(latencies, 0.99),
        };
        var error = string.Join("\n", _errors);
        if (error != "") result["error"] = error;
        PrintJson(result);
        if (error != "") Console.Error.WriteLine(error);
    }

    private static double Microseconds(double ticks) => ticks * 1e6 / Stopwatch.Frequency;

    // Nearest rank, in microseconds.
    private static double Percentile(List<long> sorted, double fraction) =>
        sorted.Count == 0 ? 0 : Microseconds(sorted[(int)Math.Ceiling(fraction * sorted.Count) - 1]);

    private static void PrintMarker(string name, long timestamp) => PrintJson(new Dictionary<string, object>
    {
        ["event"] = name,
        ["timestamp"] = WallTime(timestamp),
        ["emitted_at"] = WallTime(Stopwatch.GetTimestamp()),
    });

    private static void PrintJson(Dictionary<string, object> line)
    {
        Console.Out.WriteLine(JsonSerializer.Serialize(line));
        Console.Out.Flush();
    }

    // RFC 3339 wall time of a Stopwatch timestamp.
    private static string WallTime(long timestamp) =>
        (DateTime.UtcNow + Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), timestamp))
        .ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);
}
