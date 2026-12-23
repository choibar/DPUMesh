package io.dpumesh.grpc;

import io.netty.buffer.ByteBuf;
import io.netty.channel.AbstractChannel;
import io.netty.channel.Channel;
import io.netty.channel.ChannelConfig;
import io.netty.channel.ChannelMetadata;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelConfig;
import io.netty.channel.EventLoop;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A Netty channel over one DPUMesh stream: a client channel that connects to a
 * {@link DpumeshAddress}, or a stream a {@link DpumeshServerChannel} accepted.
 * The stream's events arrive on the DPUMesh runtime's thread and run on the
 * channel's event loop, so the channel works on any event loop.
 */
public final class DpumeshChannel extends AbstractChannel {
  private static final ChannelMetadata METADATA = new ChannelMetadata(false, 16);
  // Unread inbound bytes above which the stream withholds receive credit, as
  // the C++ endpoint does, so a reader that stops reading stops the peer.
  private static final long HOLD_BYTES = 1 << 20;

  private final DefaultChannelConfig config = new StreamConfig(this);
  private volatile boolean open = true;
  private volatile boolean active;
  private volatile SocketAddress local;
  private volatile SocketAddress remote;

  // Event loop only.
  private long accepted; // an accepted stream, until registration binds it
  private long stream; // the bound stream; 0 before and after
  private final ArrayDeque<ByteBuf> inbound = new ArrayDeque<>();
  private boolean readPending;
  private boolean eofPending;
  private boolean writePending;
  // gather()'s result: the first gatheredLength bytes of `gathered`, which the
  // native write copies before it returns. gatheredBuffers is its workspace.
  private byte[] gathered = new byte[0];
  private int gatheredLength;
  private final ArrayList<ByteBuf> gatheredBuffers = new ArrayList<>();

  private final AtomicLong inboundBytes = new AtomicLong();
  private volatile boolean creditHeld;

  /** A client channel, for {@code NettyChannelBuilder.channelType}. */
  public DpumeshChannel() {
    super(null);
  }

  DpumeshChannel(Channel parent, long accepted, SocketAddress local) {
    super(parent);
    this.accepted = accepted;
    this.local = local;
    this.active = true;
  }

  @Override
  protected AbstractUnsafe newUnsafe() {
    return new DpumeshUnsafe();
  }

  @Override
  protected boolean isCompatible(EventLoop loop) {
    return true;
  }

  @Override
  public ChannelConfig config() {
    return config;
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public boolean isActive() {
    return active;
  }

  @Override
  public ChannelMetadata metadata() {
    return METADATA;
  }

  @Override
  protected SocketAddress localAddress0() {
    return local;
  }

  @Override
  protected SocketAddress remoteAddress0() {
    return remote;
  }

  @Override
  protected void doRegister() throws IOException {
    if (accepted == 0) return;
    long handle = accepted;
    accepted = 0;
    stream = NativeBridge.bindStream(handle, new Sink());
  }

  @Override
  protected void doBind(SocketAddress address) {
    throw new UnsupportedOperationException("a DPUMesh stream has no local address to bind");
  }

  @Override
  protected void doDisconnect() {
    doClose();
  }

  @Override
  protected void doClose() {
    open = false;
    active = false;
    if (accepted != 0) {
      NativeBridge.abortUnbound(accepted);
      accepted = 0;
    }
    if (stream != 0) {
      long closing = stream;
      stream = 0;
      NativeBridge.closeStream(closing);
    }
    inbound.forEach(ByteBuf::release);
    inbound.clear();
  }

  @Override
  protected void doBeginRead() {
    readPending = true;
    drainInbound();
  }

  @Override
  protected void doWrite(ChannelOutboundBuffer outbound) throws Exception {
    if (stream == 0) throw new ClosedChannelException();
    while (true) {
      int written;
      if (gather(outbound)) {
        written = NativeBridge.writeArray(stream, gathered, 0, gatheredLength);
      } else {
        Object message = outbound.current();
        if (message == null) return;
        if (!(message instanceof ByteBuf)) {
          outbound.remove(new UnsupportedOperationException("DPUMesh writes only ByteBuf"));
          continue;
        }
        ByteBuf buffer = (ByteBuf) message;
        if (!buffer.isReadable()) {
          outbound.remove();
          continue;
        }
        written = write(buffer);
      }
      if (written == -NativeBridge.EAGAIN) {
        writePending = true; // flushed again on the stream's writable event
        return;
      }
      if (written < 0) throw new IOException("DPUMesh write failed: errno " + -written);
      outbound.removeBytes(written);
    }
  }

  // Copies the leading flushed ByteBufs that fit in one native post into
  // `gathered`, so frames flushed together take one post; false when fewer
  // than two fit.
  private boolean gather(ChannelOutboundBuffer outbound) throws Exception {
    if (outbound.size() < 2) return false;
    int limit = NativeBridge.postMax();
    gatheredLength = 0;
    outbound.forEachFlushedMessage(message -> {
      if (!(message instanceof ByteBuf)) return false;
      ByteBuf buffer = (ByteBuf) message;
      if (gatheredLength + buffer.readableBytes() > limit) return false;
      gatheredBuffers.add(buffer);
      gatheredLength += buffer.readableBytes();
      return true;
    });
    boolean gathers = gatheredBuffers.size() > 1 && gatheredLength > 0;
    if (gathers) {
      if (gathered.length < gatheredLength) gathered = new byte[limit];
      int offset = 0;
      for (ByteBuf buffer : gatheredBuffers) {
        int length = buffer.readableBytes();
        buffer.getBytes(buffer.readerIndex(), gathered, offset, length);
        offset += length;
      }
    }
    gatheredBuffers.clear();
    return gathers;
  }

  // Writes the start of `buffer`; returns the count accepted or a negative
  // errno value.
  private int write(ByteBuf buffer) {
    int index = buffer.readerIndex();
    int length = buffer.readableBytes();
    if (buffer.hasArray()) {
      return NativeBridge.writeArray(stream, buffer.array(), buffer.arrayOffset() + index, length);
    }
    ByteBuffer part = buffer.nioBufferCount() == 1
        ? buffer.internalNioBuffer(index, length)
        : buffer.nioBuffers(index, length)[0];
    if (part.isDirect()) {
      return NativeBridge.writeDirect(stream, part, part.position(), part.remaining());
    }
    return NativeBridge.writeArray(
        stream, part.array(), part.arrayOffset() + part.position(), part.remaining());
  }

  // Delivers queued inbound bytes while a read is pending, then the end of
  // input once they are all delivered.
  private void drainInbound() {
    if (readPending && !inbound.isEmpty()) {
      if (!config.isAutoRead()) readPending = false;
      ByteBuf buffer;
      while ((buffer = inbound.poll()) != null) {
        inboundBytes.addAndGet(-buffer.readableBytes());
        pipeline().fireChannelRead(buffer);
      }
      pipeline().fireChannelReadComplete();
    }
    if (creditHeld && inboundBytes.get() < HOLD_BYTES / 2 && stream != 0) {
      creditHeld = false;
      NativeBridge.resumeReceive(stream);
    }
    if (eofPending && inbound.isEmpty()) {
      eofPending = false;
      unsafe().close(unsafe().voidPromise());
    }
  }

  // Runs `task` on the event loop; false when the loop is gone, and with it
  // everything the task would touch.
  private boolean onEventLoop(Runnable task) {
    try {
      eventLoop().execute(task);
      return true;
    } catch (RejectedExecutionException e) {
      return false;
    }
  }

  // Accepts and ignores the TCP options gRPC sets: a DPUMesh stream has no
  // TCP socket.
  private static final class StreamConfig extends DefaultChannelConfig {
    StreamConfig(Channel channel) {
      super(channel);
    }

    @Override
    public <T> boolean setOption(ChannelOption<T> option, T value) {
      if (option == ChannelOption.SO_KEEPALIVE || option == ChannelOption.TCP_NODELAY) return true;
      return super.setOption(option, value);
    }
  }

  private final class DpumeshUnsafe extends AbstractUnsafe {
    @Override
    public void connect(SocketAddress address, SocketAddress localAddress, ChannelPromise promise) {
      if (!promise.setUncancellable() || !ensureOpen(promise)) return;
      if (!(address instanceof DpumeshAddress)) {
        promise.setFailure(new IllegalArgumentException(address + " is not a DpumeshAddress"));
        return;
      }
      NativeBridge.connect(((DpumeshAddress) address).service())
          .whenComplete((handle, error) ->
              onEventLoop(() -> finishConnect(handle, error, address, promise)));
    }

    private void finishConnect(
        Long handle, Throwable error, SocketAddress address, ChannelPromise promise) {
      if (error != null) {
        failConnect(error, promise);
        return;
      }
      if (!isOpen()) {
        NativeBridge.abortUnbound(handle);
        promise.tryFailure(new ClosedChannelException());
        return;
      }
      try {
        stream = NativeBridge.bindStream(handle, new Sink());
      } catch (IOException e) {
        failConnect(e, promise);
        return;
      }
      remote = address;
      local = address;
      active = true;
      if (promise.trySuccess()) pipeline().fireChannelActive();
    }

    private void failConnect(Throwable error, ChannelPromise promise) {
      promise.tryFailure(error);
      close(voidPromise());
    }

    void flushAgain() {
      flush0();
    }
  }

  // The stream's native events, on the runtime's reactor thread.
  private final class Sink implements NativeBridge.StreamSink {
    private ByteBuf receiving;

    @Override
    public ByteBuffer allocate(int length) {
      receiving = config.getAllocator().directBuffer(length);
      return receiving.nioBuffer(0, length);
    }

    @Override
    public boolean received(int length) {
      ByteBuf buffer = receiving;
      receiving = null;
      buffer.writerIndex(length);
      boolean hold = inboundBytes.addAndGet(length) > HOLD_BYTES;
      if (hold) creditHeld = true;
      boolean queued = onEventLoop(() -> {
        if (!open) {
          buffer.release();
          return;
        }
        inbound.add(buffer);
        drainInbound();
      });
      if (!queued) buffer.release();
      return queued && hold;
    }

    @Override
    public void writable() {
      onEventLoop(() -> {
        if (!writePending) return;
        writePending = false;
        ((DpumeshUnsafe) unsafe()).flushAgain();
      });
    }

    @Override
    public void eof() {
      onEventLoop(() -> {
        eofPending = true;
        drainInbound();
      });
    }

    @Override
    public void error(int errno, String message) {
      onEventLoop(() -> {
        pipeline().fireExceptionCaught(
            new IOException("DPUMesh stream failed: " + message + " (errno " + errno + ")"));
        unsafe().close(unsafe().voidPromise());
      });
    }
  }
}
