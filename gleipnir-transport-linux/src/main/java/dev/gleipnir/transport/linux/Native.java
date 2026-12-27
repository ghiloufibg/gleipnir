package dev.gleipnir.transport.linux;

import dev.gleipnir.core.GleipnirChannelException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteOrder;

/**
 * The libc calls behind the epoll transport, bound with the foreign function API. Every wrapper
 * returns the result of the system call, or {@code -errno} if it failed, so the hot paths need no
 * exceptions.
 *
 * <p>Constants are the values of Linux on x86-64 and AArch64.
 */
final class Native {

  static final int AF_INET = 2;
  static final int AF_INET6 = 10;
  static final int SOCK_STREAM = 1;
  static final int SOCK_DGRAM = 2;
  static final int SOCK_NONBLOCK = 0x800;
  static final int SOCK_CLOEXEC = 0x80000;
  static final int SOL_SOCKET = 1;
  static final int SO_REUSEADDR = 2;
  static final int SO_ERROR = 4;
  static final int IPPROTO_TCP = 6;
  static final int IPPROTO_IPV6 = 41;
  static final int TCP_NODELAY = 1;
  static final int IPV6_V6ONLY = 26;
  static final int MSG_NOSIGNAL = 0x4000;

  static final int EPOLL_CTL_ADD = 1;
  static final int EPOLL_CTL_DEL = 2;
  static final int EPOLL_CTL_MOD = 3;
  static final int EPOLLIN = 0x1;
  static final int EPOLLOUT = 0x4;
  static final int EPOLLERR = 0x8;
  static final int EPOLLHUP = 0x10;
  static final int EPOLLRDHUP = 0x2000;
  static final int EFD_CLOEXEC = 0x80000;
  static final int EFD_NONBLOCK = 0x800;

  static final int EINTR = 4;
  static final int EAGAIN = 11;
  static final int EINPROGRESS = 115;

  /** {@code struct epoll_event} is packed on x86-64 only. */
  private static final boolean PACKED_EVENT =
      System.getProperty("os.arch", "").matches("amd64|x86_64");

  static final int EVENT_SIZE = PACKED_EVENT ? 12 : 16;
  static final int EVENT_DATA_OFFSET = PACKED_EVENT ? 4 : 8;

  private static final Linker LINKER = Linker.nativeLinker();
  private static final SymbolLookup LIBC = LINKER.defaultLookup();
  private static final Linker.Option CAPTURE = Linker.Option.captureCallState("errno");
  private static final MemoryLayout CAPTURE_LAYOUT = Linker.Option.captureStateLayout();
  private static final VarHandle ERRNO =
      CAPTURE_LAYOUT.varHandle(MemoryLayout.PathElement.groupElement("errno"));
  private static final ThreadLocal<MemorySegment> CAPTURE_STATE =
      ThreadLocal.withInitial(() -> Arena.ofAuto().allocate(CAPTURE_LAYOUT));

  private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT;
  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG;
  private static final ValueLayout ADDR = ValueLayout.ADDRESS;

  private static final MethodHandle EPOLL_CREATE1 = handle("epoll_create1", INT, INT);
  private static final MethodHandle EPOLL_CTL = handle("epoll_ctl", INT, INT, INT, INT, ADDR);
  private static final MethodHandle EPOLL_WAIT = handle("epoll_wait", INT, INT, ADDR, INT, INT);
  private static final MethodHandle EVENTFD = handle("eventfd", INT, INT, INT);
  private static final MethodHandle READ = handle("read", LONG, INT, ADDR, LONG);
  private static final MethodHandle WRITE = handle("write", LONG, INT, ADDR, LONG);
  private static final MethodHandle RECV = handle("recv", LONG, INT, ADDR, LONG, INT);
  private static final MethodHandle SEND = handle("send", LONG, INT, ADDR, LONG, INT);
  private static final MethodHandle RECVFROM =
      handle("recvfrom", LONG, INT, ADDR, LONG, INT, ADDR, ADDR);
  private static final MethodHandle SENDTO =
      handle("sendto", LONG, INT, ADDR, LONG, INT, ADDR, INT);
  private static final MethodHandle SOCKET = handle("socket", INT, INT, INT, INT);
  private static final MethodHandle BIND = handle("bind", INT, INT, ADDR, INT);
  private static final MethodHandle LISTEN = handle("listen", INT, INT, INT);
  private static final MethodHandle ACCEPT4 = handle("accept4", INT, INT, ADDR, ADDR, INT);
  private static final MethodHandle CONNECT = handle("connect", INT, INT, ADDR, INT);
  private static final MethodHandle GETSOCKNAME = handle("getsockname", INT, INT, ADDR, ADDR);
  private static final MethodHandle GETPEERNAME = handle("getpeername", INT, INT, ADDR, ADDR);
  private static final MethodHandle SETSOCKOPT =
      handle("setsockopt", INT, INT, INT, INT, ADDR, INT);
  private static final MethodHandle GETSOCKOPT =
      handle("getsockopt", INT, INT, INT, INT, ADDR, ADDR);
  private static final MethodHandle CLOSE = handle("close", INT, INT);
  private static final MethodHandle SHUTDOWN = handle("shutdown", INT, INT, INT);

  private static final MethodHandle SYSCALL_SETUP =
      LINKER.downcallHandle(
          LIBC.find("syscall").orElseThrow(),
          FunctionDescriptor.of(LONG, LONG, INT, ADDR),
          Linker.Option.firstVariadicArg(1),
          CAPTURE);
  private static final MethodHandle SYSCALL_ENTER =
      LINKER.downcallHandle(
          LIBC.find("syscall").orElseThrow(),
          FunctionDescriptor.of(LONG, LONG, INT, INT, INT, INT, ADDR, LONG),
          Linker.Option.firstVariadicArg(1),
          CAPTURE);
  private static final MethodHandle MMAP =
      LINKER.downcallHandle(
          LIBC.find("mmap").orElseThrow(),
          FunctionDescriptor.of(ADDR, ADDR, LONG, INT, INT, INT, LONG),
          CAPTURE);
  private static final MethodHandle MUNMAP = handle("munmap", INT, ADDR, LONG);

  private Native() {}

  private static MethodHandle handle(
      final String name, final MemoryLayout result, final MemoryLayout... arguments) {
    final MemorySegment symbol =
        LIBC.find(name).orElseThrow(() -> new GleipnirChannelException("libc has no " + name));
    return LINKER.downcallHandle(symbol, FunctionDescriptor.of(result, arguments), CAPTURE);
  }

  private static int failure(final int result, final MemorySegment capture) {
    return result >= 0 ? result : -(int) ERRNO.get(capture, 0L);
  }

  private static long failure(final long result, final MemorySegment capture) {
    return result >= 0 ? result : -(int) ERRNO.get(capture, 0L);
  }

  private static RuntimeException unexpected(final Throwable t) {
    return t instanceof RuntimeException r ? r : new GleipnirChannelException("native call", t);
  }

  static int epollCreate() {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) EPOLL_CREATE1.invokeExact(capture, EFD_CLOEXEC), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int epollCtl(final int epfd, final int op, final int fd, final MemorySegment event) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) EPOLL_CTL.invokeExact(capture, epfd, op, fd, event), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int epollWait(
      final int epfd, final MemorySegment events, final int max, final int timeoutMillis) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure(
          (int) EPOLL_WAIT.invokeExact(capture, epfd, events, max, timeoutMillis), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int eventfd() {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) EVENTFD.invokeExact(capture, 0, EFD_NONBLOCK | EFD_CLOEXEC), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long read(final int fd, final MemorySegment buffer, final long length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((long) READ.invokeExact(capture, fd, buffer, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long write(final int fd, final MemorySegment buffer, final long length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((long) WRITE.invokeExact(capture, fd, buffer, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long recv(final int fd, final MemorySegment buffer, final long length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((long) RECV.invokeExact(capture, fd, buffer, length, 0), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long send(final int fd, final MemorySegment buffer, final long length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((long) SEND.invokeExact(capture, fd, buffer, length, MSG_NOSIGNAL), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long recvfrom(
      final int fd,
      final MemorySegment buffer,
      final long length,
      final MemorySegment address,
      final MemorySegment addressLength) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure(
          (long) RECVFROM.invokeExact(capture, fd, buffer, length, 0, address, addressLength),
          capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static long sendto(
      final int fd,
      final MemorySegment buffer,
      final long length,
      final MemorySegment address,
      final int addressLength) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure(
          (long)
              SENDTO.invokeExact(capture, fd, buffer, length, MSG_NOSIGNAL, address, addressLength),
          capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int socket(final int domain, final int type) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure(
          (int) SOCKET.invokeExact(capture, domain, type | SOCK_NONBLOCK | SOCK_CLOEXEC, 0),
          capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int bind(final int fd, final MemorySegment address, final int length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) BIND.invokeExact(capture, fd, address, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int listen(final int fd, final int backlog) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) LISTEN.invokeExact(capture, fd, backlog), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int accept(final int fd, final MemorySegment address, final MemorySegment length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure(
          (int) ACCEPT4.invokeExact(capture, fd, address, length, SOCK_NONBLOCK | SOCK_CLOEXEC),
          capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int connect(final int fd, final MemorySegment address, final int length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) CONNECT.invokeExact(capture, fd, address, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int getsockname(final int fd, final MemorySegment address, final MemorySegment length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) GETSOCKNAME.invokeExact(capture, fd, address, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int getpeername(final int fd, final MemorySegment address, final MemorySegment length) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) GETPEERNAME.invokeExact(capture, fd, address, length), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int setIntOption(final int fd, final int level, final int option, final int value) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment capture = CAPTURE_STATE.get();
      final MemorySegment holder = arena.allocate(INT);
      holder.set(INT, 0, value);
      return failure((int) SETSOCKOPT.invokeExact(capture, fd, level, option, holder, 4), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  /** The value of an int socket option, or {@code -errno}. */
  static int getIntOption(final int fd, final int level, final int option) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment capture = CAPTURE_STATE.get();
      final MemorySegment holder = arena.allocate(INT);
      final MemorySegment length = arena.allocate(INT);
      length.set(INT, 0, 4);
      final int result = (int) GETSOCKOPT.invokeExact(capture, fd, level, option, holder, length);
      return result < 0 ? failure(result, capture) : holder.get(INT, 0);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int close(final int fd) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) CLOSE.invokeExact(capture, fd), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int shutdownBoth(final int fd) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) SHUTDOWN.invokeExact(capture, fd, 2), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  /**
   * A socket in blocking mode, which is what {@code io_uring} wants: it waits for readiness itself.
   */
  static int socketBlocking(final int domain, final int type) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) SOCKET.invokeExact(capture, domain, type | SOCK_CLOEXEC, 0), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static int eventfdBlocking() {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return failure((int) EVENTFD.invokeExact(capture, 0, EFD_CLOEXEC), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static final int PROT_READ_WRITE = 0x3;
  static final int MAP_SHARED_POPULATE = 0x1 | 0x8000;

  /** {@code io_uring_setup(entries, params)}: the ring descriptor, or {@code -errno}. */
  static int ioUringSetup(final int entries, final MemorySegment params) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return (int)
          failure((long) SYSCALL_SETUP.invokeExact(capture, 425L, entries, params), capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  /** {@code io_uring_enter}: submitted count, or {@code -errno}. */
  static int ioUringEnter(
      final int ringFd,
      final int toSubmit,
      final int minComplete,
      final int flags,
      final MemorySegment argument,
      final long argumentSize) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      return (int)
          failure(
              (long)
                  SYSCALL_ENTER.invokeExact(
                      capture, 426L, ringFd, toSubmit, minComplete, flags, argument, argumentSize),
              capture);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  /** Maps a region of a file descriptor; throws if the kernel refuses. */
  static MemorySegment mmap(final long length, final int fd, final long offset) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      final MemorySegment address =
          (MemorySegment)
              MMAP.invokeExact(
                  capture,
                  MemorySegment.NULL,
                  length,
                  PROT_READ_WRITE,
                  MAP_SHARED_POPULATE,
                  fd,
                  offset);
      if (address.address() == -1L) {
        throw new GleipnirChannelException(
            "mmap failed: " + describe(-(int) ERRNO.get(capture, 0L)));
      }
      return address.reinterpret(length);
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  static void munmap(final MemorySegment region) {
    try {
      final MemorySegment capture = CAPTURE_STATE.get();
      final int ignored = (int) MUNMAP.invokeExact(capture, region, region.byteSize());
    } catch (final Throwable t) {
      throw unexpected(t);
    }
  }

  // ---- socket addresses ------------------------------------------------------------------------

  static final int SOCKADDR_STORAGE_SIZE = 128;

  static int domainOf(final SocketAddress address) {
    return ((InetSocketAddress) address).getAddress() instanceof Inet6Address ? AF_INET6 : AF_INET;
  }

  /** Writes a {@code sockaddr_in} or {@code sockaddr_in6} and returns its length. */
  static int encode(final SocketAddress socketAddress, final MemorySegment out) {
    final InetSocketAddress inet = (InetSocketAddress) socketAddress;
    final InetAddress address = inet.getAddress();
    if (address == null) {
      throw new GleipnirChannelException("unresolved address " + inet);
    }
    out.fill((byte) 0);
    final ValueLayout.OfShort shortBe = ValueLayout.JAVA_SHORT.withOrder(ByteOrder.BIG_ENDIAN);
    if (address instanceof Inet6Address v6) {
      out.set(ValueLayout.JAVA_SHORT, 0, (short) AF_INET6);
      out.set(shortBe, 2, (short) inet.getPort());
      MemorySegment.copy(MemorySegment.ofArray(v6.getAddress()), 0, out, 8, 16);
      out.set(INT, 24, v6.getScopeId());
      return 28;
    }
    out.set(ValueLayout.JAVA_SHORT, 0, (short) AF_INET);
    out.set(shortBe, 2, (short) inet.getPort());
    MemorySegment.copy(MemorySegment.ofArray(((Inet4Address) address).getAddress()), 0, out, 4, 4);
    return 16;
  }

  static InetSocketAddress decode(final MemorySegment in) {
    final ValueLayout.OfShort shortBe = ValueLayout.JAVA_SHORT.withOrder(ByteOrder.BIG_ENDIAN);
    final int family = in.get(ValueLayout.JAVA_SHORT, 0) & 0xFFFF;
    final int port = in.get(shortBe, 2) & 0xFFFF;
    try {
      if (family == AF_INET6) {
        final byte[] bytes = new byte[16];
        MemorySegment.copy(in, 8, MemorySegment.ofArray(bytes), 0, 16);
        return new InetSocketAddress(InetAddress.getByAddress(bytes), port);
      }
      final byte[] bytes = new byte[4];
      MemorySegment.copy(in, 4, MemorySegment.ofArray(bytes), 0, 4);
      return new InetSocketAddress(InetAddress.getByAddress(bytes), port);
    } catch (final UnknownHostException e) {
      throw new GleipnirChannelException("bad socket address", e);
    }
  }

  static String describe(final int negativeErrno) {
    return "errno " + -negativeErrno;
  }
}
