package dev.gleipnir.core.channel;

import dev.gleipnir.core.buffer.Buffer;
import java.net.SocketAddress;

/**
 * One UDP datagram as it travels through the pipeline of a channel from {@link
 * Transport#bindDatagram}.
 *
 * @param peer the sender of an inbound datagram, or the recipient of an outbound one
 * @param content the payload; whoever receives the datagram owns the buffer and releases it
 */
public record Datagram(SocketAddress peer, Buffer content) {}
