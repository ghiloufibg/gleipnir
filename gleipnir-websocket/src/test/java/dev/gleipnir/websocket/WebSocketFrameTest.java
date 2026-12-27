package dev.gleipnir.websocket;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.testing.EmbeddedChannel;
import dev.gleipnir.core.testing.FragmentationHarness;
import dev.gleipnir.core.testing.FragmentationHarness.Outcome;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class WebSocketFrameTest {

  private static byte[] clientFrame(final boolean fin, final int opcode, final byte[] payload) {
    final EmbeddedChannel encoder = new EmbeddedChannel(new WebSocketFrameEncoder(true));
    encoder.writeAndFlush(new WebSocketFrame(fin, opcode, payload));
    return encoder.readOutbound().toByteArray();
  }

  private static byte[] serverFrame(final boolean fin, final int opcode, final byte[] payload) {
    final EmbeddedChannel encoder = new EmbeddedChannel(new WebSocketFrameEncoder(false));
    encoder.writeAndFlush(new WebSocketFrame(fin, opcode, payload));
    return encoder.readOutbound().toByteArray();
  }

  private static byte[] concat(final byte[]... parts) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (final byte[] part : parts) {
      out.writeBytes(part);
    }
    return out.toByteArray();
  }

  private static byte[] payload(final int length) {
    final byte[] bytes = new byte[length];
    new Random(length).nextBytes(bytes);
    return bytes;
  }

  @ParameterizedTest
  @MethodSource("lengths")
  void masked_client_frames_round_trip_through_the_server_decoder(final int length) {
    final byte[] data = payload(length);
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1 << 20));

    server.writeInbound(Buffer.copyOf(clientFrame(true, WebSocketFrame.BINARY, data)));

    assertThat(server.readInbound())
        .isEqualTo(new WebSocketFrame(true, WebSocketFrame.BINARY, data));
  }

  @ParameterizedTest
  @MethodSource("lengths")
  void unmasked_server_frames_round_trip_through_the_client_decoder(final int length) {
    final byte[] data = payload(length);
    final EmbeddedChannel client = new EmbeddedChannel(new WebSocketFrameDecoder(false, 1 << 20));

    client.writeInbound(Buffer.copyOf(serverFrame(true, WebSocketFrame.BINARY, data)));

    assertThat(client.readInbound())
        .isEqualTo(new WebSocketFrame(true, WebSocketFrame.BINARY, data));
  }

  static Stream<Integer> lengths() {
    return Stream.of(0, 1, 125, 126, 127, 65535, 65536, 100_000);
  }

  @Test
  void every_split_of_a_frame_stream_decodes_identically() {
    final byte[] wire =
        concat(
            clientFrame(false, WebSocketFrame.BINARY, payload(10)),
            clientFrame(true, WebSocketFrame.PING, payload(5)),
            clientFrame(true, WebSocketFrame.CONTINUATION, payload(300)),
            clientFrame(true, WebSocketFrame.BINARY, payload(70_000)));

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new WebSocketFrameDecoder(true, 1 << 20)), wire, 10, 11);

    assertThat(outcome.errors()).isEmpty();
    assertThat(outcome.messages()).hasSize(4);
  }

  static Stream<Arguments> invalidClientFrames() {
    final byte[] masked = {1, 2, 3, 4};
    return Stream.of(
        Arguments.of("reserved bit RSV1", new byte[] {(byte) 0xC1, (byte) 0x80, 1, 2, 3, 4}, 1002),
        Arguments.of("reserved bit RSV3", new byte[] {(byte) 0x91, (byte) 0x80, 1, 2, 3, 4}, 1002),
        Arguments.of(
            "reserved opcode 3", concat(new byte[] {(byte) 0x83, (byte) 0x80}, masked), 1002),
        Arguments.of(
            "reserved opcode 11", concat(new byte[] {(byte) 0x8B, (byte) 0x80}, masked), 1002),
        Arguments.of("fragmented ping", concat(new byte[] {0x09, (byte) 0x80}, masked), 1002),
        Arguments.of(
            "oversized ping",
            concat(new byte[] {(byte) 0x89, (byte) (0x80 | 126), 0, 126}, masked),
            1002),
        Arguments.of("unmasked client frame", new byte[] {(byte) 0x81, 0x00}, 1002),
        Arguments.of(
            "non-minimal 16-bit length",
            concat(new byte[] {(byte) 0x82, (byte) (0x80 | 126), 0, 5}, masked),
            1002),
        Arguments.of(
            "non-minimal 64-bit length",
            concat(new byte[] {(byte) 0x82, (byte) (0x80 | 127), 0, 0, 0, 0, 0, 0, 0, 5}, masked),
            1002),
        Arguments.of(
            "negative 64-bit length",
            concat(
                new byte[] {(byte) 0x82, (byte) (0x80 | 127), (byte) 0x80, 0, 0, 0, 0, 0, 0, 0},
                masked),
            1002),
        Arguments.of(
            "frame over the limit",
            concat(new byte[] {(byte) 0x82, (byte) (0x80 | 126), 0x40, 0}, masked),
            1009));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidClientFrames")
  void protocol_violations_are_detected_with_the_right_close_code(
      final String description, final byte[] wire, final int closeCode) {
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 10_000));

    server.writeInbound(Buffer.copyOf(wire));

    assertThat(server.exceptions()).as(description).hasSize(1);
    assertThat(((WebSocketProtocolException) server.exceptions().iterator().next()).closeCode())
        .isEqualTo(closeCode);
  }

  @Test
  void a_masked_server_frame_is_rejected_by_the_client() {
    final EmbeddedChannel client = new EmbeddedChannel(new WebSocketFrameDecoder(false, 1000));

    client.writeInbound(Buffer.copyOf(clientFrame(true, WebSocketFrame.TEXT, new byte[3])));

    assertThat(client.exceptions()).hasSize(1);
  }

  @Test
  void masking_changes_the_bytes_on_the_wire_but_not_the_payload() {
    final byte[] data = new byte[64];
    Arrays.fill(data, (byte) 'a');

    final byte[] wire = clientFrame(true, WebSocketFrame.TEXT, data);

    assertThat(Arrays.copyOfRange(wire, 6, wire.length)).isNotEqualTo(data);
  }

  @Test
  void utf8_validation_accepts_valid_text_split_anywhere() {
    final byte[] text = "héllo wörld €uro 😀".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    for (int cut = 0; cut <= text.length; cut++) {
      final Utf8Validator validator = new Utf8Validator();
      assertThat(validator.accept(Arrays.copyOfRange(text, 0, cut), false)).isTrue();
      assertThat(validator.accept(Arrays.copyOfRange(text, cut, text.length), true))
          .as("cut at %d", cut)
          .isTrue();
    }
  }

  @ParameterizedTest
  @MethodSource("invalidUtf8")
  void utf8_validation_rejects_invalid_sequences(final String description, final byte[] bytes) {
    assertThat(new Utf8Validator().accept(bytes, true)).as(description).isFalse();
  }

  static Stream<Arguments> invalidUtf8() {
    return Stream.of(
        Arguments.of("lone continuation byte", new byte[] {(byte) 0x80}),
        Arguments.of("overlong slash", new byte[] {(byte) 0xC0, (byte) 0xAF}),
        Arguments.of("surrogate half", new byte[] {(byte) 0xED, (byte) 0xA0, (byte) 0x80}),
        Arguments.of(
            "above U+10FFFF", new byte[] {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80}),
        Arguments.of("0xFF byte", new byte[] {(byte) 0xFF}),
        Arguments.of("truncated sequence at the end", new byte[] {(byte) 0xE2, (byte) 0x82}));
  }

  @ParameterizedTest
  @MethodSource("hopelessPrefixes")
  void utf8_validation_rejects_a_cut_off_sequence_as_soon_as_it_cannot_be_valid(
      final byte[] prefix) {
    assertThat(new Utf8Validator().accept(prefix, false)).isFalse();
  }

  static Stream<byte[]> hopelessPrefixes() {
    return Stream.of(
        new byte[] {(byte) 0xF4, (byte) 0x90},
        new byte[] {(byte) 0xE0, (byte) 0x80},
        new byte[] {(byte) 0xED, (byte) 0xA0},
        new byte[] {(byte) 0xF0, (byte) 0x80},
        new byte[] {(byte) 0xE2, (byte) 0x82, 0x41});
  }

  @Test
  void utf8_validation_keeps_a_cut_off_sequence_that_can_still_be_valid() {
    final Utf8Validator validator = new Utf8Validator();

    assertThat(validator.accept(new byte[] {(byte) 0xF4, (byte) 0x8F}, false)).isTrue();
    assertThat(validator.accept(new byte[] {(byte) 0xBF, (byte) 0xBF}, true)).isTrue();
  }

  @Test
  void utf8_validation_fails_early_on_a_bad_byte_in_a_fragment() {
    final Utf8Validator validator = new Utf8Validator();

    assertThat(validator.accept(new byte[] {'o', 'k', (byte) 0xFF}, false)).isFalse();
  }

  @Test
  void handshake_keys_follow_rfc_6455() {
    assertThat(WebSocketHandshake.acceptFor("dGhlIHNhbXBsZSBub25jZQ=="))
        .isEqualTo("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    assertThat(WebSocketHandshake.isValidKey("dGhlIHNhbXBsZSBub25jZQ==")).isTrue();
    assertThat(WebSocketHandshake.isValidKey("short")).isFalse();
    assertThat(WebSocketHandshake.isValidKey(null)).isFalse();
    assertThat(WebSocketHandshake.isValidKey(WebSocketHandshake.newKey())).isTrue();
  }
}
