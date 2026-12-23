using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.InteropServices;

namespace Dpumesh.Grpc;

// One DPUMesh stream as a duplex pipe. Received bytes land in Input directly
// from the native receive, one copy; bytes written to Output are posted by a
// pump that waits for transmit credit. Completing Output closes the stream
// after the written bytes; Abort resets it.
internal sealed class NativeStream : IDuplexPipe, IAsyncDisposable
{
    // Unread input above which the stream withholds receive credit, as the C++
    // endpoint does, so a slow reader stops the peer instead of queueing.
    private const long PauseThreshold = 1024 * 1024;
    private const long ResumeThreshold = 512 * 1024;

    private static readonly unsafe Native.Callbacks* s_callbacks = CreateCallbacks();

    private readonly Pipe _input = new(new PipeOptions(
        pauseWriterThreshold: PauseThreshold, resumeWriterThreshold: ResumeThreshold,
        readerScheduler: PipeScheduler.ThreadPool, writerScheduler: PipeScheduler.Inline,
        useSynchronizationContext: false));
    private readonly Pipe _output = new(new PipeOptions(
        pauseWriterThreshold: PauseThreshold, resumeWriterThreshold: ResumeThreshold,
        readerScheduler: PipeScheduler.ThreadPool, writerScheduler: PipeScheduler.ThreadPool,
        useSynchronizationContext: false));

    // Guards the input writer and the fields below, which the reactor thread
    // and flush continuations share. Held from recv_alloc until recv on the
    // reactor thread, while the native side fills the pinned memory.
    private readonly object _inputLock = new();
    private MemoryHandle _receivePin;
    private unsafe void* _discarded; // where bytes nobody reads land
    private bool _flushPending; // the reader is behind; credit is withheld
    private bool _inputCompleted;

    // Guards the native handle: every call on it, and its close.
    private readonly object _handleLock = new();
    private IntPtr _handle;

    private readonly SemaphoreSlim _writable = new(0);
    private readonly CancellationTokenSource _closed = new();
    private Exception? _failure;
    private readonly Task _pump;

    internal unsafe NativeStream(IntPtr handle)
    {
        _handle = handle;
        var self = GCHandle.Alloc(this);
        var result = Native.StreamBind(handle, s_callbacks, GCHandle.ToIntPtr(self));
        if (result != 0)
        {
            self.Free();
            Native.StreamAbort(handle);
            throw new IOException($"dms_stream_bind failed: errno {-result}");
        }
        _pump = Task.Run(PumpAsync);
    }

    public PipeReader Input => _input.Reader;
    public PipeWriter Output => _output.Writer;

    // Fires once the stream fails, is reset or is closed.
    public CancellationToken Closed => _closed.Token;

    // Resets the stream; pending and later reads and writes fail with `reason`.
    public void Abort(Exception? reason = null)
    {
        Fail(reason ?? new IOException("DPUMesh stream aborted"));
        CloseNative(abort: true);
    }

    // Closes the stream after the bytes already written.
    public async ValueTask DisposeAsync()
    {
        await _output.Writer.CompleteAsync().ConfigureAwait(false);
        await _pump.ConfigureAwait(false);
    }

    private async Task PumpAsync()
    {
        var reader = _output.Reader;
        Exception? error = null;
        try
        {
            while (true)
            {
                var result = await reader.ReadAsync().ConfigureAwait(false);
                if (Volatile.Read(ref _failure) is { } failure) throw failure;
                var buffer = result.Buffer;
                foreach (var segment in buffer)
                {
                    await WriteAsync(segment).ConfigureAwait(false);
                }
                reader.AdvanceTo(buffer.End);
                if (result.IsCompleted) break;
            }
        }
        catch (Exception e)
        {
            error = e;
        }
        await reader.CompleteAsync(error).ConfigureAwait(false);
        CloseNative(abort: error != null);
        lock (_inputLock) CompleteInput(error);
    }

    private async ValueTask WriteAsync(ReadOnlyMemory<byte> data)
    {
        while (!data.IsEmpty)
        {
            var written = WriteSome(data.Span);
            if (written > 0)
            {
                data = data.Slice((int)written);
                continue;
            }
            if (written != -Native.EAGAIN)
            {
                throw Volatile.Read(ref _failure)
                    ?? new IOException($"DPUMesh write failed: errno {-written}");
            }
            // One writable event follows; a stale one only retries.
            await _writable.WaitAsync().ConfigureAwait(false);
            if (Volatile.Read(ref _failure) is { } failure) throw failure;
        }
    }

    // Returns the count accepted, or a negative errno value.
    private unsafe nint WriteSome(ReadOnlySpan<byte> data)
    {
        lock (_handleLock)
        {
            if (_handle == IntPtr.Zero) return -Native.EPIPE;
            fixed (byte* bytes = data)
            {
                return Native.StreamWrite(_handle, bytes, (nuint)data.Length);
            }
        }
    }

    private void CloseNative(bool abort)
    {
        lock (_handleLock)
        {
            if (_handle == IntPtr.Zero) return;
            if (abort) Native.StreamAbort(_handle);
            else Native.StreamClose(_handle);
            _handle = IntPtr.Zero;
        }
        _closed.Cancel();
    }

    private void Fail(Exception error)
    {
        Interlocked.CompareExchange(ref _failure, error, null);
        lock (_inputLock) CompleteInput(error);
        _writable.Release();
        _output.Reader.CancelPendingRead();
    }

    // Requires _inputLock.
    private void CompleteInput(Exception? error)
    {
        if (_inputCompleted) return;
        _inputCompleted = true;
        _input.Writer.Complete(error);
    }

    // Requires _inputLock. The credit withheld meanwhile returns in OnFlushed.
    private void AwaitFlush(ValueTask<FlushResult> flush)
    {
        _flushPending = true;
        flush.AsTask().ContinueWith(static (_, state) => ((NativeStream)state!).OnFlushed(),
            this, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private void OnFlushed()
    {
        lock (_inputLock)
        {
            if (!_inputCompleted)
            {
                // Publishes the bytes that arrived during the last flush.
                var flush = _input.Writer.FlushAsync();
                if (!flush.IsCompleted)
                {
                    AwaitFlush(flush);
                    return;
                }
                if (flush.Result.IsCompleted) CompleteInput(null);
            }
            _flushPending = false;
        }
        lock (_handleLock)
        {
            if (_handle != IntPtr.Zero) Native.StreamResume(_handle);
        }
    }

    private static NativeStream StreamOf(IntPtr ctx) => (NativeStream)GCHandle.FromIntPtr(ctx).Target!;

    private static unsafe Native.Callbacks* CreateCallbacks()
    {
        var callbacks = (Native.Callbacks*)NativeMemory.Alloc((nuint)sizeof(Native.Callbacks));
        callbacks->RecvAlloc = &OnRecvAlloc;
        callbacks->Recv = &OnRecv;
        callbacks->Writable = &OnWritable;
        callbacks->Eof = &OnEof;
        callbacks->Error = &OnError;
        callbacks->Released = &OnReleased;
        return callbacks;
    }

    [UnmanagedCallersOnly]
    private static unsafe IntPtr OnRecvAlloc(IntPtr ctx, nuint length)
    {
        var self = StreamOf(ctx);
        Monitor.Enter(self._inputLock);
        try
        {
            if (self._inputCompleted)
            {
                self._discarded = NativeMemory.Alloc(length);
                return (IntPtr)self._discarded;
            }
            var memory = self._input.Writer.GetMemory((int)length);
            self._receivePin = memory.Pin();
            return (IntPtr)self._receivePin.Pointer;
        }
        catch
        {
            Monitor.Exit(self._inputLock);
            return IntPtr.Zero;
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnRecv(IntPtr ctx, IntPtr buffer, nuint length)
    {
        var self = StreamOf(ctx);
        try
        {
            if (self._discarded != null)
            {
                NativeMemory.Free(self._discarded);
                self._discarded = null;
                return Native.RecvOk;
            }
            self._receivePin.Dispose();
            var writer = self._input.Writer;
            writer.Advance((int)length);
            if (self._flushPending) return Native.RecvHold;
            var flush = writer.FlushAsync();
            if (flush.IsCompleted)
            {
                if (flush.Result.IsCompleted) self.CompleteInput(null);
                return Native.RecvOk;
            }
            self.AwaitFlush(flush);
            return Native.RecvHold;
        }
        catch
        {
            return Native.RecvOk;
        }
        finally
        {
            Monitor.Exit(self._inputLock);
        }
    }

    [UnmanagedCallersOnly]
    private static void OnWritable(IntPtr ctx)
    {
        try { StreamOf(ctx)._writable.Release(); } catch { }
    }

    [UnmanagedCallersOnly]
    private static void OnEof(IntPtr ctx)
    {
        try
        {
            var self = StreamOf(ctx);
            lock (self._inputLock) self.CompleteInput(null);
        }
        catch { }
    }

    [UnmanagedCallersOnly]
    private static void OnError(IntPtr ctx, int err, IntPtr message)
    {
        try
        {
            var text = Marshal.PtrToStringUTF8(message);
            StreamOf(ctx).Fail(new IOException($"DPUMesh stream failed: {text} (errno {err})"));
        }
        catch { }
    }

    [UnmanagedCallersOnly]
    private static void OnReleased(IntPtr ctx)
    {
        try { GCHandle.FromIntPtr(ctx).Free(); } catch { }
    }
}
