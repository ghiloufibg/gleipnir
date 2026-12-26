package dev.gleipnir.core.testing;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelHandler;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Safety net for every decoder: feeds the same wire bytes in many different splits and requires the
 * decoded result to be identical each time.
 *
 * <p>Strategies: all at once, one byte at a time, every possible two-way split, and random splits
 * into many pieces. Buffers are compared by content; other messages by {@code equals}. Exceptions
 * must match by type.
 */
public final class FragmentationHarness {

  /** What a pipeline produced for one way of feeding the bytes. */
  public record Outcome(List<Object> messages, List<String> errors) {}

  private FragmentationHarness() {}

  /**
   * Asserts that every split of {@code wire} decodes like the unsplit input.
   *
   * @param pipeline creates a fresh handler list for each run (decoders hold state)
   * @param randomRuns number of random multi-way splits to try
   * @return the outcome of the unsplit run, for further assertions
   * @throws AssertionError on the first split that differs
   */
  public static Outcome assertSplitInvariant(
      final Supplier<List<ChannelHandler>> pipeline,
      final byte[] wire,
      final int randomRuns,
      final long seed) {
    final Outcome expected = run(pipeline, List.of(wire));
    check(expected, run(pipeline, byteByByte(wire)), "one byte at a time");
    for (int cut = 1; cut < wire.length; cut++) {
      check(
          expected,
          run(
              pipeline,
              List.of(
                  Arrays.copyOfRange(wire, 0, cut), Arrays.copyOfRange(wire, cut, wire.length))),
          "split at " + cut);
    }
    final Random random = new Random(seed);
    for (int i = 0; i < randomRuns; i++) {
      check(expected, run(pipeline, randomSplit(wire, random)), "random split #" + i);
    }
    return expected;
  }

  /** Feeds the chunks to a fresh pipeline and records the outcome, then closes the channel. */
  public static Outcome run(
      final Supplier<List<ChannelHandler>> pipeline, final List<byte[]> chunks) {
    final EmbeddedChannel channel =
        new EmbeddedChannel(pipeline.get().toArray(ChannelHandler[]::new));
    for (final byte[] chunk : chunks) {
      channel.writeInbound(Buffer.copyOf(chunk));
    }
    channel.disconnect();
    final List<Object> messages = new ArrayList<>();
    for (final Object message : channel.inboundMessages()) {
      messages.add(normalize(message));
    }
    final List<String> errors = new ArrayList<>();
    for (final Throwable error : channel.exceptions()) {
      errors.add(error.getClass().getName());
    }
    return new Outcome(messages, errors);
  }

  private static void check(final Outcome expected, final Outcome actual, final String strategy) {
    if (!expected.equals(actual)) {
      throw new AssertionError(
          "decoding differs for strategy '"
              + strategy
              + "'\n  unsplit: "
              + describe(expected)
              + "\n  actual:  "
              + describe(actual));
    }
  }

  private static String describe(final Outcome outcome) {
    return outcome.messages().size()
        + " message(s) "
        + outcome.messages().stream().map(FragmentationHarness::show).toList()
        + ", errors "
        + outcome.errors();
  }

  private static String show(final Object message) {
    return message instanceof ByteBuffer bytes
        ? "bytes" + Arrays.toString(toArray(bytes))
        : String.valueOf(message);
  }

  private static Object normalize(final Object message) {
    return message instanceof Buffer buffer ? ByteBuffer.wrap(buffer.toByteArray()) : message;
  }

  private static byte[] toArray(final ByteBuffer buffer) {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  private static List<byte[]> byteByByte(final byte[] wire) {
    final List<byte[]> chunks = new ArrayList<>();
    for (final byte b : wire) {
      chunks.add(new byte[] {b});
    }
    return chunks;
  }

  private static List<byte[]> randomSplit(final byte[] wire, final Random random) {
    final List<byte[]> chunks = new ArrayList<>();
    int position = 0;
    while (position < wire.length) {
      final int size = 1 + random.nextInt(Math.max(1, Math.min(wire.length - position, 16)));
      chunks.add(Arrays.copyOfRange(wire, position, position + size));
      position += size;
    }
    return chunks;
  }
}
