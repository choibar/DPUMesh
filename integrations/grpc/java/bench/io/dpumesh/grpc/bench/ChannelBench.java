package io.dpumesh.grpc.bench;

import com.sun.management.OperatingSystemMXBean;
import io.dpumesh.grpc.DpumeshGrpc;
import io.grpc.CallOptions;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * channel-bench for grpc-java: the peer of integrations/grpc/go/cmd/channel-bench.
 * It speaks the same wire (/dmesh.ChannelBench/Echo, a 64-byte raw request
 * echoed unchanged, bytes 0-7 the little-endian sequence number and 8-15 the
 * worker ID), takes the same flags and prints the same JSON lines, over
 * DPUMesh or, with -tcp host:port, kernel TCP. -start-file is not supported.
 * native_dials counts each connection's transitions to READY: grpc-java
 * exposes no dial hook.
 */
public final class ChannelBench {
  private static final int PAYLOAD_BYTES = 64;

  private static final MethodDescriptor.Marshaller<byte[]> RAW =
      new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
          return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
          try {
            return stream.readAllBytes();
          } catch (IOException e) {
            throw Status.INTERNAL.withCause(e).asRuntimeException();
          }
        }
      };

  private static final MethodDescriptor<byte[], byte[]> ECHO =
      MethodDescriptor.<byte[], byte[]>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName("dmesh.ChannelBench/Echo")
          .setRequestMarshaller(RAW)
          .setResponseMarshaller(RAW)
          .build();

  private ChannelBench() {}

  public static void main(String[] args) throws Exception {
    try {
      Map<String, String> flags = parseFlags(args);
      String tcp = flags.getOrDefault("tcp", "");
      String mode = flags.getOrDefault("mode", "client");
      if (mode.equals("server")) {
        runServer(tcp);
        return;
      }
      if (!mode.equals("client")) throw new IllegalArgumentException("unknown mode " + mode);
      System.exit(new Client(new Config(flags, tcp)).run() ? 0 : 1);
    } catch (IllegalArgumentException e) {
      System.err.println(e.getMessage());
      System.exit(2);
    }
  }

  // Accepts -name value, -name=value and the -- forms, as Go's flag package does.
  private static Map<String, String> parseFlags(String[] args) {
    Map<String, String> flags = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (!args[i].startsWith("-")) {
        throw new IllegalArgumentException("unexpected argument " + args[i]);
      }
      String flag = args[i].replaceFirst("^--?", "");
      int equals = flag.indexOf('=');
      if (equals >= 0) {
        flags.put(flag.substring(0, equals), flag.substring(equals + 1));
      } else if (i + 1 < args.length) {
        flags.put(flag, args[++i]);
      } else {
        throw new IllegalArgumentException("flag -" + flag + " needs a value");
      }
    }
    return flags;
  }

  private static InetSocketAddress socketAddress(String hostPort) {
    int colon = hostPort.lastIndexOf(':');
    return new InetSocketAddress(
        hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
  }

  private static void runServer(String tcp) throws Exception {
    ServerServiceDefinition service = ServerServiceDefinition.builder("dmesh.ChannelBench")
        .addMethod(ECHO, ServerCalls.asyncUnaryCall((request, response) -> {
          response.onNext(request);
          response.onCompleted();
        }))
        .build();
    NettyServerBuilder builder = tcp.isEmpty()
        ? DpumeshGrpc.serverBuilder()
        : NettyServerBuilder.forAddress(socketAddress(tcp));
    Server server = builder.addService(service).build().start();
    System.err.println("CHANNEL_BENCH_SERVER_READY service="
        + (tcp.isEmpty() ? System.getenv("DPUMESH_SERVICE") : tcp));
    // SIGTERM and SIGINT stop the server gracefully and exit 0; the DPUMesh
    // runtime closes in its shutdown hook.
    CountDownLatch stop = new CountDownLatch(1);
    for (String name : List.of("TERM", "INT")) {
      sun.misc.Signal.handle(new sun.misc.Signal(name), signal -> stop.countDown());
    }
    stop.await();
    server.shutdown();
    if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
      server.shutdownNow();
      server.awaitTermination(5, TimeUnit.SECONDS);
    }
    System.err.println("CHANNEL_BENCH_SERVER_CLOSED");
    System.exit(0);
  }

  // The client's flags; times in nanoseconds.
  private static final class Config {
    final int connections;
    final int concurrency;
    final long warmup;
    final long duration;
    final long rpcTimeout;
    final String tcp;
    final String target;

    Config(Map<String, String> flags, String tcp) {
      connections = Integer.parseInt(flags.getOrDefault("connections", "1"));
      concurrency = Integer.parseInt(flags.getOrDefault("concurrency", "64"));
      warmup = parseDuration(flags.getOrDefault("warmup", "3s"));
      duration = parseDuration(flags.getOrDefault("duration", "10s"));
      rpcTimeout = parseDuration(flags.getOrDefault("rpc-timeout", "5s"));
      this.tcp = tcp;
      target = System.getenv("DPUMESH_SERVICE_IP") + ":" + System.getenv("DPUMESH_SERVICE_PORT");
      boolean addressed =
          !tcp.isEmpty() || (isSet("DPUMESH_SERVICE_IP") && isSet("DPUMESH_SERVICE_PORT"));
      if (!addressed || connections < 1 || connections > 4 || concurrency < connections
          || duration <= 0) {
        throw new IllegalArgumentException(
            "set DPUMESH_SERVICE_IP/PORT for the client, connections 1..4, "
                + "concurrency >= connections, and valid durations");
      }
    }

    private static boolean isSet(String variable) {
      String value = System.getenv(variable);
      return value != null && !value.isEmpty();
    }

    // Go time.ParseDuration for one number and one unit of ns, us, ms, s, m or h.
    private static long parseDuration(String text) {
      String unit = text.replaceFirst("^[0-9.]+", "");
      double value = Double.parseDouble(text.substring(0, text.length() - unit.length()));
      switch (unit) {
        case "ns": return (long) value;
        case "us": return (long) (value * 1e3);
        case "ms": return (long) (value * 1e6);
        case "s": return (long) (value * 1e9);
        case "m": return (long) (value * 60e9);
        case "h": return (long) (value * 3600e9);
        default: throw new IllegalArgumentException("invalid duration " + text);
      }
    }

    // How many of the RPC loops connection `index` carries.
    int loopsOf(int index) {
      return concurrency / connections + (index < concurrency % connections ? 1 : 0);
    }

    CallOptions callOptions() {
      return CallOptions.DEFAULT.withDeadlineAfter(rpcTimeout, TimeUnit.NANOSECONDS);
    }
  }

  // A channel on its own connection, and how often it reached READY.
  private static final class Connection {
    final ManagedChannel channel;
    final AtomicLong dials = new AtomicLong();

    Connection(Config config) {
      NettyChannelBuilder builder = config.tcp.isEmpty()
          ? DpumeshGrpc.channelBuilder(config.target)
          : NettyChannelBuilder.forAddress(socketAddress(config.tcp));
      channel = builder.usePlaintext().disableRetry().build();
      countDials(ConnectivityState.IDLE);
    }

    private void countDials(ConnectivityState last) {
      ConnectivityState state = channel.getState(false);
      if (state == ConnectivityState.READY && last != ConnectivityState.READY) {
        dials.incrementAndGet();
      }
      if (state == ConnectivityState.SHUTDOWN) return;
      channel.notifyWhenStateChanged(state, () -> countDials(state));
    }
  }

  private static final class Client {
    private final Config config;
    private final List<Connection> connections = new ArrayList<>();
    private final List<RpcLoop> loops = new ArrayList<>();
    private final List<String> errors = new ArrayList<>();
    private long rpcErrors;
    // The measurement window, in System.nanoTime().
    private long start;
    private long end;
    private volatile boolean canceled;
    private CountDownLatch runningLoops;
    private double cpuPercent;
    private double cpuSampleSeconds;

    Client(Config config) {
      this.config = config;
    }

    // Prints the result line; true when every RPC succeeded.
    boolean run() throws Exception {
      for (int i = 0; i < config.connections && errors.isEmpty(); i++) openConnection(i);
      if (errors.isEmpty()) runLoad();
      for (RpcLoop loop : loops) {
        if (loop.error == null) continue;
        rpcErrors++;
        errors.add(loop.error);
      }
      for (Connection connection : connections) connection.channel.shutdown();
      for (Connection connection : connections) {
        connection.channel.awaitTermination(10, TimeUnit.SECONDS);
        long dials = connection.dials.get();
        if (dials != 1) errors.add("expected one connection per channel, got " + dials);
      }
      printResult();
      return errors.isEmpty();
    }

    // Connects with one RPC, before the load.
    private void openConnection(int index) {
      Connection connection = new Connection(config);
      connections.add(connection);
      byte[] payload = new byte[PAYLOAD_BYTES];
      Arrays.fill(payload, (byte) (index + 1));
      try {
        byte[] reply = ClientCalls.blockingUnaryCall(
            connection.channel, ECHO, config.callOptions(), payload);
        if (!Arrays.equals(reply, payload)) throw new IllegalStateException("payload mismatch");
      } catch (RuntimeException e) {
        rpcErrors++;
        errors.add("connection " + (index + 1) + " preflight: " + e.getMessage());
      }
    }

    private void runLoad() throws Exception {
      System.err.println("PREFLIGHT_OK connections=" + config.connections + " concurrency="
          + Arrays.toString(loopsPerConnection()) + " payload=" + PAYLOAD_BYTES + "B");
      for (int i = 0; i < config.connections; i++) {
        for (int j = 0; j < config.loopsOf(i); j++) {
          loops.add(new RpcLoop(loops.size(), connections.get(i)));
        }
      }
      runningLoops = new CountDownLatch(loops.size());
      start = System.nanoTime() + config.warmup;
      end = start + config.duration;
      for (RpcLoop loop : loops) loop.issue();
      sampleCpu();
      if (!runningLoops.await(
          config.rpcTimeout + TimeUnit.SECONDS.toNanos(30), TimeUnit.NANOSECONDS)) {
        errors.add("workers still running after the measurement");
      }
    }

    // Marks the window's start and end on stdout, for a harness to take its
    // own samples, and records this process's CPU use between them.
    private void sampleCpu() throws InterruptedException {
      OperatingSystemMXBean process =
          (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
      sleepUntil(start);
      long startCpu = process.getProcessCpuTime();
      long startedAt = System.nanoTime();
      printMarker("measure_start", start);
      sleepUntil(end);
      cpuSampleSeconds = (System.nanoTime() - startedAt) / 1e9;
      cpuPercent = 100 * (process.getProcessCpuTime() - startCpu) / 1e9 / cpuSampleSeconds;
      printMarker("measure_end", end);
    }

    private static void sleepUntil(long deadline) throws InterruptedException {
      long left;
      while ((left = deadline - System.nanoTime()) > 0) TimeUnit.NANOSECONDS.sleep(left);
    }

    private int[] loopsPerConnection() {
      int[] counts = new int[config.connections];
      Arrays.setAll(counts, config::loopsOf);
      return counts;
    }

    // One closed RPC loop: each completion issues the next call.
    private final class RpcLoop implements StreamObserver<byte[]> {
      final int id;
      final Connection connection;
      final byte[] payload = new byte[PAYLOAD_BYTES];
      byte[] reply;
      long sequence;
      long issuedAt;
      long completed;
      long[] latencies = new long[16384]; // the first latencyCount, in the window
      int latencyCount;
      String error;

      RpcLoop(int id, Connection connection) {
        this.id = id;
        this.connection = connection;
        Arrays.fill(payload, (byte) (id + 1));
        ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).putLong(8, id);
      }

      void issue() {
        if (canceled || System.nanoTime() >= end) {
          runningLoops.countDown();
          return;
        }
        sequence++;
        ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).putLong(0, sequence);
        reply = null;
        issuedAt = System.nanoTime();
        ClientCalls.asyncUnaryCall(
            connection.channel.newCall(ECHO, config.callOptions()), payload.clone(), this);
      }

      @Override
      public void onNext(byte[] value) {
        reply = value;
      }

      @Override
      public void onError(Throwable failure) {
        fail(Status.fromThrowable(failure).toString());
      }

      @Override
      public void onCompleted() {
        long now = System.nanoTime();
        if (!Arrays.equals(reply, payload)) {
          fail("payload mismatch: " + PAYLOAD_BYTES + " bytes sent, "
              + (reply == null ? 0 : reply.length) + " received");
          return;
        }
        if (connection.dials.get() != 1) {
          fail("unexpected reconnect: " + connection.dials.get() + " connections");
          return;
        }
        completed++;
        if (now >= start && now < end) {
          if (latencyCount == latencies.length) {
            latencies = Arrays.copyOf(latencies, latencyCount * 2);
          }
          latencies[latencyCount++] = now - issuedAt;
        }
        issue();
      }

      // The first failure ends the run.
      private void fail(String message) {
        error = "worker " + id + " request " + sequence + ": " + message;
        canceled = true;
        runningLoops.countDown();
      }
    }

    private void printResult() {
      long[] latencies = loops.stream()
          .flatMapToLong(loop -> Arrays.stream(loop.latencies, 0, loop.latencyCount))
          .sorted()
          .toArray();
      if (errors.isEmpty() && latencies.length == 0) {
        errors.add("no successful RPC completions in measurement window");
      }
      long[] dials = connections.stream().mapToLong(connection -> connection.dials.get()).toArray();
      double elapsed = (end - start) / 1e9;
      JsonLine result = new JsonLine("result")
          .add("ok", errors.isEmpty())
          .add("connections", config.connections)
          .add("concurrency", config.concurrency)
          .add("concurrency_per_conn", Arrays.toString(loopsPerConnection()).replace(" ", ""))
          .add("payload_bytes", PAYLOAD_BYTES)
          .add("warmup_seconds", config.warmup / 1e9)
          .add("duration_seconds", config.duration / 1e9)
          .add("elapsed_secs", elapsed)
          .add("client_process_cpu_pct", cpuPercent)
          .add("client_cpu_sample_seconds", cpuSampleSeconds)
          .addText("measurement_start", wallTime(start))
          .addText("measurement_end", wallTime(end))
          .add("completed", latencies.length)
          .add("total_completed_including_warmup_and_drain",
              loops.stream().mapToLong(loop -> loop.completed).sum())
          .add("rpc_errors", rpcErrors)
          .add("native_dials", Arrays.toString(dials).replace(" ", ""))
          .add("reconnects", Arrays.stream(dials).map(count -> Math.max(0, count - 1)).sum())
          .add("qps", elapsed > 0 ? latencies.length / elapsed : 0)
          .add("latency_mean_us", Arrays.stream(latencies).average().orElse(0) / 1e3)
          .add("latency_p50_us", percentile(latencies, 0.5))
          .add("latency_p99_us", percentile(latencies, 0.99));
      String error = String.join("\n", errors);
      if (!errors.isEmpty()) result.addText("error", error);
      result.print();
      if (!errors.isEmpty()) System.err.println(error);
    }

    // Nearest rank, in microseconds.
    private static double percentile(long[] sorted, double fraction) {
      if (sorted.length == 0) return 0;
      return sorted[(int) Math.ceil(fraction * sorted.length) - 1] / 1e3;
    }

    private static void printMarker(String event, long at) {
      new JsonLine(event)
          .addText("timestamp", wallTime(at))
          .addText("emitted_at", Instant.now().toString())
          .print();
    }

    // The wall time of a System.nanoTime() instant.
    private static String wallTime(long nanoTime) {
      return Instant.now().plusNanos(nanoTime - System.nanoTime()).toString();
    }
  }

  // One JSON object on a line of stdout.
  private static final class JsonLine {
    private final StringBuilder text;

    JsonLine(String event) {
      text = new StringBuilder("{\"event\":\"").append(event).append('"');
    }

    // `value` prints as JSON: a number, a boolean or an array of numbers.
    JsonLine add(String name, Object value) {
      text.append(",\"").append(name).append("\":").append(value);
      return this;
    }

    JsonLine addText(String name, String value) {
      String escaped = value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
      return add(name, "\"" + escaped + "\"");
    }

    void print() {
      System.out.println(text.append('}'));
      System.out.flush();
    }
  }
}
