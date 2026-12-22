using System.Runtime.InteropServices;

namespace Dpumesh.Grpc;

/// <summary>
/// The process's DPUMesh runtime: one channel opened from the DPUMESH_*
/// configuration on first use and closed when the process exits.
/// </summary>
public sealed unsafe class DpumeshRuntime
{
    private static readonly Lazy<DpumeshRuntime> s_shared = new(() => new DpumeshRuntime());

    // Guards the fields below. The callback thread reads _accept without it:
    // Close holds it until that thread has ended.
    private readonly object _lock = new();
    private IntPtr _runtime;
    private Action<NativeStream>? _accept;

    private DpumeshRuntime()
    {
        var version = Native.GetAbiVersion();
        if (version != Native.AbiVersion)
        {
            throw new InvalidOperationException($"libdpumesh_stream ABI {version} is not {Native.AbiVersion}");
        }
        const int ErrorLength = 256;
        var error = stackalloc byte[ErrorLength];
        _runtime = Native.RuntimeOpen(error, ErrorLength);
        if (_runtime == IntPtr.Zero)
        {
            throw new IOException("DPUMesh runtime: " + Marshal.PtrToStringUTF8((IntPtr)error));
        }
        AppDomain.CurrentDomain.ProcessExit += (_, _) => Close();
    }

    /// <summary>True when DPUMESH_ENABLE is "1".</summary>
    public static bool Enabled => Environment.GetEnvironmentVariable("DPUMESH_ENABLE") == "1";

    internal static DpumeshRuntime Shared => s_shared.Value;

    // Opens a stream to a "<host>:<port>" service target. A stream that
    // arrives after `cancellationToken` fired is reset.
    internal Task<NativeStream> ConnectAsync(string service, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_runtime == IntPtr.Zero, this);
            var pending = new PendingConnect(cancellationToken);
            Native.Connect(_runtime, service, &OnConnected, GCHandle.ToIntPtr(GCHandle.Alloc(pending)));
            return pending.Task;
        }
    }

    // Routes the streams the DPU delivers for this process's service to
    // `accept`, on the runtime's callback thread.
    internal void Listen(Action<NativeStream> accept)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_runtime == IntPtr.Zero, this);
            _accept = accept;
            var result = Native.Listen(_runtime, &OnAccepted, IntPtr.Zero);
            if (result != 0) throw new IOException($"dms_listen failed: errno {-result}");
        }
    }

    internal void StopListening(Action<NativeStream> accept)
    {
        lock (_lock)
        {
            if (_accept != accept) return;
            _accept = null;
            if (_runtime != IntPtr.Zero) Native.Listen(_runtime, null, IntPtr.Zero);
        }
    }

    private void Close()
    {
        lock (_lock)
        {
            if (_runtime == IntPtr.Zero) return;
            _accept = null;
            Native.RuntimeClose(_runtime);
            _runtime = IntPtr.Zero;
        }
    }

    [UnmanagedCallersOnly]
    private static void OnConnected(IntPtr ctx, IntPtr stream, int err, IntPtr message)
    {
        try
        {
            var handle = GCHandle.FromIntPtr(ctx);
            var pending = (PendingConnect)handle.Target!;
            handle.Free();
            if (stream != IntPtr.Zero)
            {
                pending.Complete(stream);
                return;
            }
            pending.Fail(new IOException(
                $"DPUMesh connect failed: {Marshal.PtrToStringUTF8(message)} (errno {err})"));
        }
        catch { }
    }

    // Binds the stream at once, so the bytes that arrive before the
    // application takes it have a place to go.
    [UnmanagedCallersOnly]
    private static void OnAccepted(IntPtr ctx, IntPtr handle)
    {
        try
        {
            var stream = new NativeStream(handle);
            if (Shared._accept is { } accept) accept(stream);
            else stream.Abort();
        }
        catch { }
    }

    private sealed class PendingConnect
    {
        private readonly TaskCompletionSource<NativeStream> _connected =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationTokenRegistration _cancellation;

        public PendingConnect(CancellationToken cancellationToken)
        {
            _cancellation = cancellationToken.Register(() => _connected.TrySetCanceled());
        }

        public Task<NativeStream> Task => _connected.Task;

        public void Complete(IntPtr handle)
        {
            _cancellation.Dispose();
            try
            {
                var stream = new NativeStream(handle);
                if (!_connected.TrySetResult(stream)) stream.Abort();
            }
            catch (IOException error)
            {
                _connected.TrySetException(error);
            }
        }

        public void Fail(Exception error)
        {
            _cancellation.Dispose();
            _connected.TrySetException(error);
        }
    }
}
