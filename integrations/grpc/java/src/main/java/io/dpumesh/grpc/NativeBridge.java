package io.dpumesh.grpc;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

// The process's DPUMesh runtime over the stream C ABI
// (integrations/grpc/cpp/include/dpumesh_stream.h), through libdpumesh_jni.
// The runtime opens on first use and closes at JVM shutdown: a process that
// exits with its channel open leaves the DPU to find it gone mid-stream.
final class NativeBridge {
  static final int EAGAIN = 11;

  // A bound stream's events, delivered on the runtime's reactor thread.
  interface StreamSink {
    // Returns direct memory for `length` received bytes, or null to fail the stream.
    ByteBuffer allocate(int length);

    // The memory from allocate now holds `length` bytes. Returns true to
    // withhold the stream's receive credit until resumeReceive.
    boolean received(int length);

    void writable();

    void eof();

    void error(int errno, String message);
  }

  private static final Object lock = new Object();
  private static long runtime; // guarded by lock
  private static boolean closed; // guarded by lock
  private static volatile int postMax;
  private static volatile LongConsumer acceptor;
  private static final Map<Long, CompletableFuture<Long>> connects = new ConcurrentHashMap<>();
  private static final AtomicLong nextRequest = new AtomicLong(1);

  private NativeBridge() {}

  private static long runtime() {
    synchronized (lock) {
      if (runtime != 0) return runtime;
      if (closed) throw new IllegalStateException("the DPUMesh runtime is closed");
      loadJni();
      try {
        runtime = openRuntime();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      postMax = runtimePostMax(runtime);
      Runtime.getRuntime().addShutdownHook(new Thread(NativeBridge::close, "dpumesh-close"));
      return runtime;
    }
  }

  private static void loadJni() {
    String resource = "/native/linux-x86_64/libdpumesh_jni.so";
    try (InputStream in = NativeBridge.class.getResourceAsStream(resource)) {
      if (in != null) {
        Path file = Files.createTempFile("libdpumesh_jni", ".so");
        file.toFile().deleteOnExit();
        Files.copy(in, file, StandardCopyOption.REPLACE_EXISTING);
        System.load(file.toString());
        return;
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    System.loadLibrary("dpumesh_jni");
  }

  private static void close() {
    synchronized (lock) {
      closed = true;
      if (runtime == 0) return;
      acceptor = null;
      closeRuntime(runtime);
      runtime = 0;
    }
  }

  // The largest write that takes one native post. Set once a stream exists.
  static int postMax() {
    return postMax;
  }

  // Routes the streams the DPU delivers for this process's service to `onStream`.
  static void listen(LongConsumer onStream) {
    synchronized (lock) {
      long current = runtime();
      acceptor = onStream;
      int result = setListening(current, true);
      if (result != 0) throw new IllegalStateException("dms_listen failed: errno " + -result);
    }
  }

  static void stopListening(LongConsumer onStream) {
    synchronized (lock) {
      if (acceptor != onStream) return;
      acceptor = null;
      if (runtime != 0) setListening(runtime, false);
    }
  }

  // Opens a stream to a "<host>:<port>" service target. A stream that arrives
  // after the future was cancelled is reset.
  static CompletableFuture<Long> connect(String service) {
    long current = runtime();
    long request = nextRequest.getAndIncrement();
    CompletableFuture<Long> connected = new CompletableFuture<>();
    connects.put(request, connected);
    startConnect(current, service, request);
    return connected;
  }

  // Upcall, on the runtime's callback thread.
  private static void onAccept(long handle) {
    LongConsumer target = acceptor;
    if (target == null) {
      abortUnbound(handle);
    } else {
      target.accept(handle);
    }
  }

  // Upcall, on the runtime's callback thread. `handle` is 0 on failure.
  private static void onConnect(long request, long handle, int errno, String message) {
    CompletableFuture<Long> connected = connects.remove(request);
    if (handle == 0) {
      connected.completeExceptionally(
          new IOException("DPUMesh connect failed: " + message + " (errno " + errno + ")"));
    } else if (!connected.complete(handle)) {
      abortUnbound(handle);
    }
  }

  private static native long openRuntime() throws IOException;

  private static native void closeRuntime(long runtime);

  private static native int runtimePostMax(long runtime);

  private static native int setListening(long runtime, boolean listening);

  private static native void startConnect(long runtime, String service, long request);

  // Starts deliveries to `sink` and returns the bound stream the calls below
  // take. On failure the stream is reset.
  static native long bindStream(long handle, StreamSink sink) throws IOException;

  // The writes return the count accepted, or a negative errno value.
  static native int writeDirect(long stream, ByteBuffer buffer, int offset, int length);

  static native int writeArray(long stream, byte[] array, int offset, int length);

  static native void resumeReceive(long stream);

  // Closes the stream after the bytes already written and frees it.
  static native void closeStream(long stream);

  // Resets a stream that was never bound and frees it.
  static native void abortUnbound(long handle);
}
