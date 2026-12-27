package dev.gleipnir.websocket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.testing.EmbeddedChannel;
import dev.gleipnir.core.testing.FragmentationHarness;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class WebSocketCompressionTest {

  private static final byte[] NO_MASK = {0, 0, 0, 0};

  private static byte[] bytes(final int... values) {
    final byte[] out = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      out[i] = (byte) values[i];
    }
    return out;
  }

  private static byte[] textFrameStart(
      final int declaredLength, final byte[] mask, final int... first) {
    final byte[] header = bytes(0x81, 0x80 | declaredLength);
    final byte[] body = new byte[first.length];
    for (int i = 0; i < first.length; i++) {
      body[i] = (byte) (first[i] ^ mask[i & 3]);
    }
    final byte[] out = new byte[header.length + mask.length + body.length];
    System.arraycopy(header, 0, out, 0, header.length);
    System.arraycopy(mask, 0, out, header.length, mask.length);
    System.arraycopy(body, 0, out, header.length + mask.length, body.length);
    return out;
  }

  @Test
  void invalid_utf8_fails_while_the_frame_is_still_incomplete() {
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1 << 20));

    server.writeInbound(Buffer.copyOf(textFrameStart(100, NO_MASK, 'o', 'k', 0xC3, 0x28)));

    assertThat(server.exceptions()).hasSize(1);
    assertThat(((WebSocketProtocolException) server.exceptions().iterator().next()).closeCode())
        .isEqualTo(1007);
    assertThat(server.readInbound()).isNull();
  }

  @Test
  void the_early_check_unmasks_with_the_right_key_offset() {
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1 << 20));
    final byte[] mask = bytes(0x11, 0x22, 0x33, 0x44);

    server.writeInbound(Buffer.copyOf(textFrameStart(100, mask, 'a', 'b', 'c', 'd', 'e', 0xFF)));

    assertThat(server.exceptions()).hasSize(1);
  }

  @Test
  void valid_text_arriving_in_pieces_is_not_rejected_by_the_early_check() {
    final byte[] text = "héllo wörld €uro 😀".getBytes(StandardCharsets.UTF_8);
    final EmbeddedChannel encoder = new EmbeddedChannel(new WebSocketFrameEncoder(true));
    encoder.writeAndFlush(new WebSocketFrame(true, WebSocketFrame.TEXT, text));
    final byte[] wire = encoder.readOutbound().toByteArray();

    final var outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.of(new WebSocketFrameDecoder(true, 1 << 20)), wire, 20, 5);

    assertThat(outcome.errors()).isEmpty();
    assertThat(outcome.messages()).hasSize(1);
  }

  @Test
  void a_character_cut_off_at_the_end_of_the_message_is_rejected() {
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1 << 20));

    server.writeInbound(Buffer.copyOf(textFrameStart(2, NO_MASK, 'a', 0xE2)));

    assertThat(server.exceptions()).hasSize(1);
  }

  @Test
  void rsv1_is_accepted_on_the_first_data_frame_only_when_compression_was_negotiated() {
    final byte[] compressedText = {(byte) 0xC1, (byte) 0x80, 0, 0, 0, 0};
    final EmbeddedChannel with = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1000, true));
    final EmbeddedChannel without = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1000));

    with.writeInbound(Buffer.copyOf(compressedText));
    without.writeInbound(Buffer.copyOf(compressedText));

    assertThat(with.exceptions()).isEmpty();
    assertThat(((WebSocketFrame) with.readInbound()).compressed()).isTrue();
    assertThat(without.exceptions()).hasSize(1);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("misplacedRsv1")
  void rsv1_on_continuation_and_control_frames_is_a_protocol_error(
      final String description, final byte[] wire) {
    final EmbeddedChannel server = new EmbeddedChannel(new WebSocketFrameDecoder(true, 1000, true));

    server.writeInbound(Buffer.copyOf(wire));

    assertThat(server.exceptions()).as(description).hasSize(1);
  }

  static Stream<Arguments> misplacedRsv1() {
    return Stream.of(
        Arguments.of("continuation", bytes(0xC0, 0x80, 0, 0, 0, 0)),
        Arguments.of("ping", bytes(0xC9, 0x80, 0, 0, 0, 0)),
        Arguments.of("close", bytes(0xC8, 0x80, 0, 0, 0, 0)),
        Arguments.of("rsv2", bytes(0xA1, 0x80, 0, 0, 0, 0)));
  }

  @Test
  void the_encoder_sets_rsv1_on_compressed_frames() {
    final EmbeddedChannel encoder = new EmbeddedChannel(new WebSocketFrameEncoder(false));

    encoder.writeAndFlush(new WebSocketFrame(true, WebSocketFrame.TEXT, new byte[2], true));

    assertThat(encoder.readOutbound().toByteArray()[0] & 0xFF).isEqualTo(0xC1);
  }

  private static PerMessageDeflate.Agreement agreement(final String... offers) {
    return PerMessageDeflate.negotiate(List.of(offers));
  }

  @Test
  void a_plain_offer_is_accepted_without_parameters() {
    assertThat(agreement("permessage-deflate").headerValue()).isEqualTo("permessage-deflate");
  }

  @Test
  void no_context_takeover_requests_are_echoed() {
    assertThat(
            agreement("permessage-deflate; client_no_context_takeover; server_no_context_takeover")
                .headerValue())
        .isEqualTo("permessage-deflate; server_no_context_takeover; client_no_context_takeover");
  }

  @Test
  void client_max_window_bits_may_be_offered_with_or_without_a_value() {
    assertThat(agreement("permessage-deflate; client_max_window_bits")).isNotNull();
    assertThat(agreement("permessage-deflate; client_max_window_bits=10")).isNotNull();
    assertThat(agreement("permessage-deflate; client_max_window_bits=16")).isNull();
  }

  @Test
  void a_smaller_server_window_is_accepted_and_echoed() {
    assertThat(agreement("permessage-deflate; server_max_window_bits=10").headerValue())
        .isEqualTo("permessage-deflate; server_max_window_bits=10");
    assertThat(agreement("permessage-deflate; server_max_window_bits=15").headerValue())
        .isEqualTo("permessage-deflate");
    assertThat(agreement("permessage-deflate; server_max_window_bits=7")).isNull();
    assertThat(agreement("permessage-deflate; server_max_window_bits")).isNull();
  }

  @Test
  void the_first_offer_that_can_be_honoured_wins() {
    final PerMessageDeflate.Agreement chosen =
        agreement(
            "permessage-deflate; server_max_window_bits=7, permessage-deflate; client_no_context_takeover");

    assertThat(chosen.clientNoContextTakeover()).isTrue();
  }

  @ParameterizedTest
  @MethodSource("unusableOffers")
  void malformed_or_unknown_offers_are_declined(final String offer) {
    assertThat(agreement(offer)).isNull();
  }

  static Stream<String> unusableOffers() {
    return Stream.of(
        "x-webkit-deflate-frame",
        "permessage-deflate; unknown_parameter",
        "permessage-deflate; server_no_context_takeover; server_no_context_takeover",
        "permessage-deflate; server_no_context_takeover=1",
        "permessage-deflate; client_max_window_bits=abc");
  }

  @Test
  void without_an_offer_there_is_no_agreement() {
    assertThat(PerMessageDeflate.negotiate(List.of())).isNull();
  }

  @Test
  void the_client_rejects_parameters_it_did_not_offer() {
    assertThatThrownBy(
            () ->
                PerMessageDeflate.acceptResponse(
                    List.of("permessage-deflate; client_max_window_bits=10")))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PerMessageDeflate.acceptResponse(List.of("something-else")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static PerMessageDeflate[] pair(final PerMessageDeflate.Agreement agreement) {
    return new PerMessageDeflate[] {
      new PerMessageDeflate(agreement, true, 1 << 20),
      new PerMessageDeflate(agreement, false, 1 << 20)
    };
  }

  @Test
  void messages_survive_a_round_trip_in_both_directions() {
    final PerMessageDeflate[] sides = pair(new PerMessageDeflate.Agreement(false, false));
    final byte[] message = "hello hello hello hello hello".getBytes(StandardCharsets.UTF_8);

    assertThat(sides[1].decompress(sides[0].compress(message))).isEqualTo(message);
    assertThat(sides[0].decompress(sides[1].compress(message))).isEqualTo(message);
  }

  @Test
  void the_window_carries_over_unless_context_takeover_is_refused() {
    final byte[] message =
        "the same sentence again and again, ".repeat(20).getBytes(StandardCharsets.UTF_8);
    final PerMessageDeflate[] keeping = pair(new PerMessageDeflate.Agreement(false, false));
    final PerMessageDeflate[] resetting = pair(new PerMessageDeflate.Agreement(true, true));

    final byte[] firstKept = keeping[0].compress(message);
    final byte[] secondKept = keeping[0].compress(message);
    final byte[] firstReset = resetting[0].compress(message);
    final byte[] secondReset = resetting[0].compress(message);

    assertThat(secondKept.length).isLessThan(firstKept.length);
    assertThat(secondReset).hasSize(firstReset.length);
    assertThat(keeping[1].decompress(firstKept)).isEqualTo(message);
    assertThat(keeping[1].decompress(secondKept)).isEqualTo(message);
    assertThat(resetting[1].decompress(firstReset)).isEqualTo(message);
    assertThat(resetting[1].decompress(secondReset)).isEqualTo(message);
  }

  @Test
  void the_client_side_uses_the_client_flag_for_what_it_sends() {
    final PerMessageDeflate.Agreement onlyClient = new PerMessageDeflate.Agreement(false, true);
    final PerMessageDeflate server = new PerMessageDeflate(onlyClient, true, 1 << 20);
    final PerMessageDeflate client = new PerMessageDeflate(onlyClient, false, 1 << 20);
    final byte[] message = "abcabcabcabcabcabcabcabc".repeat(10).getBytes(StandardCharsets.UTF_8);

    final byte[] fromClient1 = client.compress(message);
    final byte[] fromClient2 = client.compress(message);
    final byte[] fromServer1 = server.compress(message);
    final byte[] fromServer2 = server.compress(message);

    assertThat(fromClient2).hasSize(fromClient1.length);
    assertThat(fromServer2.length).isLessThan(fromServer1.length);
  }

  @Test
  void a_decompression_bomb_is_stopped_at_the_message_limit() {
    final PerMessageDeflate sender =
        new PerMessageDeflate(new PerMessageDeflate.Agreement(false, false), true, 1 << 20);
    final PerMessageDeflate receiver =
        new PerMessageDeflate(new PerMessageDeflate.Agreement(false, false), false, 10_000);
    final byte[] bomb = sender.compress(new byte[5_000_000]);

    assertThat(bomb.length).isLessThan(10_000);
    assertThatThrownBy(() -> receiver.decompress(bomb))
        .isInstanceOfSatisfying(
            WebSocketProtocolException.class, e -> assertThat(e.closeCode()).isEqualTo(1009));
  }

  @Test
  void garbage_is_reported_as_invalid_payload_data() {
    final PerMessageDeflate receiver =
        new PerMessageDeflate(new PerMessageDeflate.Agreement(false, false), false, 1 << 20);

    assertThatThrownBy(() -> receiver.decompress(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF)))
        .isInstanceOfSatisfying(
            WebSocketProtocolException.class, e -> assertThat(e.closeCode()).isEqualTo(1007));
  }

  @Test
  void a_closed_codec_refuses_further_work() {
    final PerMessageDeflate codec =
        new PerMessageDeflate(new PerMessageDeflate.Agreement(false, false), true, 1000);
    codec.close();

    assertThatThrownBy(() -> codec.compress(new byte[1])).isInstanceOf(IllegalStateException.class);
    codec.close();
  }
}
