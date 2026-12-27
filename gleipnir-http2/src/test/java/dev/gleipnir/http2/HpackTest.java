package dev.gleipnir.http2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.gleipnir.http.HttpHeaders.Header;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class HpackTest {

  private static byte[] hex(final String text) {
    return HexFormat.of().parseHex(text.replace(" ", ""));
  }

  private static HpackDecoder decoder() {
    return new HpackDecoder(4096, 1 << 20);
  }

  @Test
  void rfc_7541_c_4_requests_with_huffman_and_a_dynamic_table() {
    final HpackDecoder decoder = decoder();

    assertThat(decoder.decode(hex("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff")))
        .containsExactly(
            new Header(":method", "GET"),
            new Header(":scheme", "http"),
            new Header(":path", "/"),
            new Header(":authority", "www.example.com"));
    assertThat(decoder.decode(hex("8286 84be 5886 a8eb 1064 9cbf")))
        .containsExactly(
            new Header(":method", "GET"),
            new Header(":scheme", "http"),
            new Header(":path", "/"),
            new Header(":authority", "www.example.com"),
            new Header("cache-control", "no-cache"));
    assertThat(decoder.decode(hex("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf")))
        .containsExactly(
            new Header(":method", "GET"),
            new Header(":scheme", "https"),
            new Header(":path", "/index.html"),
            new Header(":authority", "www.example.com"),
            new Header("custom-key", "custom-value"));
  }

  @Test
  void rfc_7541_c_3_requests_without_huffman() {
    final HpackDecoder decoder = decoder();

    assertThat(decoder.decode(hex("8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d")))
        .hasSize(4)
        .contains(new Header(":authority", "www.example.com"));
    assertThat(decoder.decode(hex("8286 84be 5808 6e6f 2d63 6163 6865")))
        .contains(new Header("cache-control", "no-cache"));
  }

  @Test
  void rfc_7541_c_5_responses_evict_from_a_small_table() {
    final HpackDecoder decoder = new HpackDecoder(256, 1 << 20);

    final List<Header> first =
        decoder.decode(
            hex(
                "4803 3330 3258 0770 7269 7661 7465 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133"
                    + " 2032 303a 3133 3a32 3120 474d 546e 1768 7474 7073 3a2f 2f77 7777 2e65 7861"
                    + " 6d70 6c65 2e63 6f6d"));
    final List<Header> second = decoder.decode(hex("4803 3330 37c1 c0bf"));

    assertThat(first)
        .contains(new Header(":status", "302"), new Header("cache-control", "private"));
    assertThat(second)
        .containsExactly(
            new Header(":status", "307"),
            new Header("cache-control", "private"),
            new Header("date", "Mon, 21 Oct 2013 20:13:21 GMT"),
            new Header("location", "https://www.example.com"));
  }

  @Test
  void the_encoder_output_is_decoded_to_the_same_headers() {
    final List<Header> headers =
        List.of(
            new Header(":status", "200"),
            new Header("content-type", "text/html; charset=utf-8"),
            new Header("x-custom", "value with spaces and symbols !#$%&'()*+"),
            new Header("content-length", "12345"),
            new Header("set-cookie", "a=b; Path=/; HttpOnly"));

    final byte[] encoded = new HpackEncoder().encode(headers);

    assertThat(decoder().decode(encoded)).isEqualTo(headers);
  }

  @Test
  void huffman_round_trips_every_byte_value_and_random_strings() {
    final byte[] all = new byte[256];
    for (int i = 0; i < 256; i++) {
      all[i] = (byte) i;
    }
    final Random random = new Random(11);
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    Huffman.encode(all, out);
    assertThat(Huffman.decode(out.toByteArray(), 0, out.size())).isEqualTo(all);
    for (int run = 0; run < 200; run++) {
      final byte[] data = new byte[random.nextInt(200)];
      random.nextBytes(data);
      final ByteArrayOutputStream encoded = new ByteArrayOutputStream();
      Huffman.encode(data, encoded);
      assertThat(encoded.size()).isEqualTo(Huffman.encodedLength(data));
      assertThat(Huffman.decode(encoded.toByteArray(), 0, encoded.size())).isEqualTo(data);
    }
  }

  @Test
  void huffman_padding_longer_than_seven_bits_is_an_error() {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    Huffman.encode("a".getBytes(StandardCharsets.US_ASCII), out);
    final byte[] padded = new byte[out.size() + 1];
    System.arraycopy(out.toByteArray(), 0, padded, 0, out.size());
    padded[padded.length - 1] = (byte) 0xFF;

    assertThatThrownBy(() -> Huffman.decode(padded, 0, padded.length))
        .isInstanceOf(Http2Exception.class);
  }

  @Test
  void huffman_padding_that_is_not_all_ones_is_an_error() {
    // 'a' is 00011 (5 bits); padding 000 is not a prefix of EOS.
    assertThatThrownBy(() -> Huffman.decode(new byte[] {0x18}, 0, 1))
        .isInstanceOf(Http2Exception.class);
  }

  @Test
  void malformed_blocks_are_compression_errors() {
    assertThatThrownBy(() -> decoder().decode(hex("80"))).isInstanceOf(Http2Exception.class);
    assertThatThrownBy(() -> decoder().decode(hex("ff ff ff ff ff ff")))
        .isInstanceOf(Http2Exception.class);
    assertThatThrownBy(() -> decoder().decode(hex("00 05 61"))).isInstanceOf(Http2Exception.class);
    assertThatThrownBy(() -> decoder().decode(hex("be")))
        .as("dynamic index with an empty table")
        .isInstanceOf(Http2Exception.class);
  }

  @Test
  void a_table_size_update_must_come_first_and_stay_within_the_limit() {
    assertThatThrownBy(() -> decoder().decode(hex("82 3f e1 1f")))
        .as("update after a field")
        .isInstanceOf(Http2Exception.class);
    assertThatThrownBy(() -> new HpackDecoder(100, 1000).decode(hex("3f e1 1f")))
        .as("update above the advertised size")
        .isInstanceOf(Http2Exception.class);
    assertThat(decoder().decode(hex("20 82"))).containsExactly(new Header(":method", "GET"));
  }

  @Test
  void integers_use_continuation_bytes_beyond_the_prefix() {
    // RFC 7541 C.1.2: 1337 with a 5-bit prefix is 1f 9a 0a; as an index it needs the 7-bit form.
    assertThatThrownBy(() -> decoder().decode(hex("ff 9a 0a")))
        .as("index 1337 is outside the table")
        .isInstanceOf(Http2Exception.class);
  }

  @Test
  void oversized_literals_are_rejected() {
    final HpackDecoder small = new HpackDecoder(4096, 10);

    assertThatThrownBy(
            () ->
                small.decode(
                    new HpackEncoder().encode(List.of(new Header("x", "0123456789abcdef")))))
        .isInstanceOf(Http2Exception.class);
  }
}
