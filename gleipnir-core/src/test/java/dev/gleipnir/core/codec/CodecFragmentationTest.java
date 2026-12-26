package dev.gleipnir.core.codec;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.GleipnirCodecException;
import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.testing.EmbeddedChannel;
import dev.gleipnir.core.testing.FragmentationHarness;
import dev.gleipnir.core.testing.FragmentationHarness.Outcome;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class CodecFragmentationTest {

  private static final long SEED = 42;

  private static byte[] lengthPrefixed(final LengthFieldType type, final byte[]... payloads) {
    final Buffer wire = Buffer.heap(64);
    for (final byte[] payload : payloads) {
      switch (type) {
        case BYTE -> wire.writeByte(payload.length);
        case SHORT -> wire.writeShort(payload.length);
        case INT -> wire.writeInt(payload.length);
        case LONG -> wire.writeLong(payload.length);
        case VARINT -> wire.writeVarInt(payload.length);
      }
      wire.writeBytes(payload);
    }
    return wire.toByteArray();
  }

  private static byte[] randomPayload(final Random random, final int length) {
    final byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }

  private static List<byte[]> payloadsOf(final Outcome outcome) {
    return outcome.messages().stream().map(m -> ((ByteBuffer) m).array()).toList();
  }

  @ParameterizedTest
  @EnumSource(LengthFieldType.class)
  void length_field_frames_decode_identically_for_every_split(final LengthFieldType type) {
    final Random random = new Random(SEED);
    final byte[][] payloads = {
      randomPayload(random, 0),
      randomPayload(random, 1),
      randomPayload(random, 127),
      randomPayload(random, 200)
    };
    final byte[] wire = lengthPrefixed(type, payloads);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new LengthFieldFrameDecoder(type, 1024)),
            wire,
            200,
            SEED);

    assertThat(payloadsOf(outcome)).hasSize(4);
    assertThat(payloadsOf(outcome).get(3)).isEqualTo(payloads[3]);
    assertThat(outcome.errors()).isEmpty();
  }

  @Test
  void length_field_with_large_varint_prefix_decodes_identically() {
    final byte[] payload = randomPayload(new Random(SEED), 20_000);
    final byte[] wire = lengthPrefixed(LengthFieldType.VARINT, payload);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () ->
                List.<ChannelHandler>of(new LengthFieldFrameDecoder(LengthFieldType.VARINT, 65536)),
            wire,
            10,
            SEED);

    assertThat(payloadsOf(outcome)).singleElement().isEqualTo(payload);
  }

  @Test
  void delimiter_frames_decode_identically_for_every_split() {
    final byte[] wire = "alpha\r\nbeta\n\ngamma\r\n".getBytes(StandardCharsets.US_ASCII);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(DelimiterFrameDecoder.lines(64)), wire, 200, SEED);

    assertThat(outcome.messages())
        .extracting(m -> new String(((ByteBuffer) m).array(), StandardCharsets.US_ASCII))
        .containsExactly("alpha", "beta", "", "gamma");
  }

  @Test
  void multi_byte_delimiter_and_kept_delimiter_decode_identically() {
    final byte[] delimiter = {0, 1};
    final byte[] wire = {9, 8, 0, 1, 7, 0, 0, 1, 6, 0};

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new DelimiterFrameDecoder(delimiter, 16, false)),
            wire,
            100,
            SEED);

    assertThat(payloadsOf(outcome))
        .containsExactly(new byte[] {9, 8, 0, 1}, new byte[] {7, 0, 0, 1});
  }

  @Test
  void fixed_length_frames_decode_identically_for_every_split() {
    final byte[] wire = randomPayload(new Random(SEED), 35);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new FixedLengthFrameDecoder(8)), wire, 100, SEED);

    assertThat(outcome.messages()).hasSize(4);
  }

  @Test
  void oversized_length_field_fails_identically_for_every_split() {
    final byte[] wire = lengthPrefixed(LengthFieldType.INT, new byte[2000]);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new LengthFieldFrameDecoder(LengthFieldType.INT, 100)),
            wire,
            50,
            SEED);

    assertThat(outcome.messages()).isEmpty();
    assertThat(outcome.errors()).containsExactly(GleipnirCodecException.class.getName());
  }

  @Test
  void frames_before_a_corrupt_frame_are_still_delivered() {
    final Buffer wire = Buffer.heap(16);
    wire.writeByte(2).writeBytes(new byte[] {1, 2});
    wire.writeByte(5);

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(new LengthFieldFrameDecoder(LengthFieldType.BYTE, 10)),
            wire.toByteArray(),
            50,
            SEED);

    assertThat(outcome.messages()).hasSize(1);
    assertThat(outcome.errors()).isEmpty();
  }

  @Test
  void delimiter_never_arriving_fails_once_the_limit_is_exceeded() {
    final byte[] wire = new byte[500];
    java.util.Arrays.fill(wire, (byte) 'a');

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            () -> List.<ChannelHandler>of(DelimiterFrameDecoder.lines(100)), wire, 20, SEED);

    assertThat(outcome.errors()).containsExactly(GleipnirCodecException.class.getName());
  }

  @Test
  void bytes_after_a_corrupt_frame_are_discarded() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(new LengthFieldFrameDecoder(LengthFieldType.BYTE, 1));

    channel.writeInbound(Buffer.copyOf(new byte[] {5}));
    channel.writeInbound(Buffer.copyOf(new byte[] {1, 0, 1, 0}));

    assertThat(channel.exceptions()).hasSize(1);
    assertThat(channel.inboundMessages()).isEmpty();
  }

  @Test
  void leftover_partial_frame_at_close_is_not_delivered() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(new LengthFieldFrameDecoder(LengthFieldType.BYTE, 10));

    channel.writeInbound(Buffer.copyOf(new byte[] {4, 1, 2}));
    channel.disconnect();

    assertThat(channel.inboundMessages()).isEmpty();
  }

  @Test
  void removing_a_decoder_hands_unconsumed_bytes_to_the_next_handler() {
    final LengthFieldFrameDecoder decoder = new LengthFieldFrameDecoder(LengthFieldType.BYTE, 10);
    final EmbeddedChannel channel = new EmbeddedChannel(decoder);

    channel.writeInbound(Buffer.copyOf(new byte[] {1, 9, 7, 7}));
    channel.pipeline().remove(decoder);

    assertThat(channel.inboundMessages()).hasSize(2);
    final Object leftover = channel.inboundMessages().stream().skip(1).findFirst().orElseThrow();
    assertThat(((Buffer) leftover).toByteArray()).containsExactly(7, 7);
  }

  @ParameterizedTest
  @EnumSource(
      value = LengthFieldType.class,
      names = {"BYTE", "SHORT", "INT", "LONG", "VARINT"})
  void encoder_output_is_decoded_back(final LengthFieldType type) {
    final EmbeddedChannel encoder = new EmbeddedChannel(new LengthFieldFrameEncoder(type, 1000));
    final byte[] payload = randomPayload(new Random(SEED), 200);
    encoder.writeAndFlush(Buffer.copyOf(payload));
    final ByteArrayOutputStream wire = new ByteArrayOutputStream();
    wire.writeBytes(encoder.readOutbound().toByteArray());

    final EmbeddedChannel decoder = new EmbeddedChannel(new LengthFieldFrameDecoder(type, 1000));
    decoder.writeInbound(Buffer.copyOf(wire.toByteArray()));

    assertThat(((Buffer) decoder.readInbound()).toByteArray()).isEqualTo(payload);
  }

  @Test
  void encoder_rejects_frames_that_do_not_fit_the_prefix() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(new LengthFieldFrameEncoder(LengthFieldType.BYTE, 1000));

    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> channel.write(Buffer.copyOf(new byte[300])))
        .isInstanceOf(GleipnirCodecException.class);
  }

  @Test
  void string_codecs_round_trip() {
    final EmbeddedChannel channel = new EmbeddedChannel(new StringDecoder(), new StringEncoder());

    channel.writeInbound(Buffer.copyOf("héllo".getBytes(StandardCharsets.UTF_8)));
    channel.write("wörld");

    assertThat(channel.readInbound()).isEqualTo("héllo");
    assertThat(channel.readOutbound().toString(StandardCharsets.UTF_8)).isEqualTo("wörld");
  }
}
