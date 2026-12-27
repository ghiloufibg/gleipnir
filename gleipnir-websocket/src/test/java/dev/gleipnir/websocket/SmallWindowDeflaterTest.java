package dev.gleipnir.websocket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SmallWindowDeflaterTest {

  private static final byte[] TAIL = {0, 0, (byte) 0xFF, (byte) 0xFF};

  private static byte[] inflate(final Inflater inflater, final byte[] compressed)
      throws DataFormatException {
    final byte[] input = Arrays.copyOf(compressed, compressed.length + TAIL.length);
    System.arraycopy(TAIL, 0, input, compressed.length, TAIL.length);
    inflater.setInput(input);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final byte[] buffer = new byte[4096];
    while (!inflater.needsInput()) {
      final int read = inflater.inflate(buffer);
      out.write(buffer, 0, read);
    }
    return out.toByteArray();
  }

  private static byte[] text(final int length, final long seed) {
    final Random random = new Random(seed);
    final String[] words = {"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"};
    final StringBuilder builder = new StringBuilder();
    while (builder.length() < length) {
      builder.append(words[random.nextInt(words.length)]).append(' ');
    }
    return builder.substring(0, length).getBytes(StandardCharsets.UTF_8);
  }

  @ParameterizedTest
  @ValueSource(ints = {8, 9, 10, 11, 12, 13, 14, 15})
  void output_is_valid_deflate_for_every_window_size(final int bits) throws DataFormatException {
    final SmallWindowDeflater deflater = new SmallWindowDeflater(bits);
    final Inflater inflater = new Inflater(true);
    final byte[] random = new byte[5000];
    new Random(bits).nextBytes(random);

    for (final byte[] message :
        new byte[][] {
          new byte[0],
          {42},
          "abcabcabcabcabcabc".getBytes(StandardCharsets.UTF_8),
          text(100_000, bits),
          random,
          new byte[70_000]
        }) {
      assertThat(inflate(inflater, deflater.deflate(message))).isEqualTo(message);
    }
    inflater.end();
  }

  @Test
  void the_window_carries_over_to_the_next_message() throws DataFormatException {
    final SmallWindowDeflater deflater = new SmallWindowDeflater(12);
    final Inflater inflater = new Inflater(true);
    final byte[] message = new byte[2000];
    new Random(1).nextBytes(message);

    final byte[] first = deflater.deflate(message);
    final byte[] second = deflater.deflate(message);

    assertThat(inflate(inflater, first)).isEqualTo(message);
    assertThat(inflate(inflater, second)).isEqualTo(message);
    assertThat(second.length).isLessThan(first.length / 4);
    inflater.end();
  }

  @Test
  void after_a_reset_the_next_message_stands_alone() throws DataFormatException {
    final SmallWindowDeflater deflater = new SmallWindowDeflater(12);
    final byte[] message = text(2000, 2);

    final byte[] first = deflater.deflate(message);
    deflater.reset();
    final byte[] second = deflater.deflate(message);

    final Inflater fresh = new Inflater(true);
    assertThat(inflate(fresh, second)).isEqualTo(message);
    assertThat(second).isEqualTo(first);
    fresh.end();
  }

  @Test
  void matches_never_reach_further_back_than_the_window() {
    final byte[] block = new byte[1000];
    new Random(7).nextBytes(block);
    final byte[] twice = new byte[2000];
    System.arraycopy(block, 0, twice, 0, 1000);
    System.arraycopy(block, 0, twice, 1000, 1000);

    final int small = new SmallWindowDeflater(8).deflate(twice).length;
    final int large = new SmallWindowDeflater(15).deflate(twice).length;

    assertThat(small).isGreaterThan(1900);
    assertThat(large).isLessThan(1300);
  }

  @Test
  void window_bits_outside_8_to_15_are_rejected() {
    assertThatThrownBy(() -> new SmallWindowDeflater(7))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SmallWindowDeflater(16))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void a_connection_compresses_with_the_negotiated_window() {
    final PerMessageDeflate.Agreement agreement =
        PerMessageDeflate.negotiate(
            java.util.List.of("permessage-deflate; server_max_window_bits=9"));
    final PerMessageDeflate server = new PerMessageDeflate(agreement, true, 1 << 20);
    final PerMessageDeflate client = new PerMessageDeflate(agreement, false, 1 << 20);
    final byte[] message = text(50_000, 3);

    assertThat(client.decompress(server.compress(message))).isEqualTo(message);
    assertThat(client.decompress(server.compress(message))).isEqualTo(message);
    server.close();
    client.close();
  }
}
