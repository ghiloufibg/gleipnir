package dev.gleipnir.http;

import static org.assertj.core.api.Assertions.assertThat;

import dev.gleipnir.core.buffer.Buffer;
import dev.gleipnir.core.channel.ChannelHandler;
import dev.gleipnir.core.testing.EmbeddedChannel;
import dev.gleipnir.core.testing.FragmentationHarness;
import dev.gleipnir.core.testing.FragmentationHarness.Outcome;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class HttpDecoderTest {

  private static byte[] bytes(final String text) {
    return text.getBytes(StandardCharsets.ISO_8859_1);
  }

  private static List<ChannelHandler> requestPipeline() {
    return List.of(new HttpRequestDecoder(HttpLimits.defaults()));
  }

  private static List<HttpRequest> decodeRequests(final String wire) {
    final EmbeddedChannel channel =
        new EmbeddedChannel(new HttpRequestDecoder(HttpLimits.defaults()));
    channel.writeInbound(Buffer.copyOf(bytes(wire)));
    return channel.inboundMessages().stream().map(HttpRequest.class::cast).toList();
  }

  private static Throwable failureOf(final String wire, final HttpLimits limits) {
    final EmbeddedChannel channel = new EmbeddedChannel(new HttpRequestDecoder(limits));
    channel.writeInbound(Buffer.copyOf(bytes(wire)));
    return channel.exceptions().stream().findFirst().orElse(null);
  }

  @Test
  void a_simple_get_is_parsed() {
    final List<HttpRequest> requests =
        decodeRequests("GET /index.html?a=1 HTTP/1.1\r\nHost: example.com\r\nAccept: */*\r\n\r\n");

    assertThat(requests)
        .singleElement()
        .satisfies(
            request -> {
              assertThat(request.method()).isEqualTo("GET");
              assertThat(request.path()).isEqualTo("/index.html");
              assertThat(request.query()).isEqualTo("a=1");
              assertThat(request.headers().get("host")).isEqualTo("example.com");
              assertThat(request.body()).isEmpty();
              assertThat(request.keepAlive()).isTrue();
            });
  }

  @Test
  void every_split_of_a_pipelined_stream_decodes_identically() {
    final String wire =
        "GET /a HTTP/1.1\r\nHost: x\r\n\r\n"
            + "POST /b HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello"
            + "POST /c HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
            + "5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nTrailer-X: y\r\n\r\n"
            + "HEAD /d HTTP/1.0\r\n\r\n";

    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            HttpDecoderTest::requestPipeline, bytes(wire), 300, 7);

    assertThat(outcome.errors()).isEmpty();
    assertThat(outcome.messages()).hasSize(4);
    final HttpRequest chunked = (HttpRequest) outcome.messages().get(2);
    assertThat(chunked.bodyAsString()).isEqualTo("hello world");
    assertThat(((HttpRequest) outcome.messages().get(3)).keepAlive()).isFalse();
  }

  @Test
  void every_split_of_a_malformed_request_fails_the_same_way() {
    final Outcome outcome =
        FragmentationHarness.assertSplitInvariant(
            HttpDecoderTest::requestPipeline,
            bytes("GET / HTTP/1.1\r\nHost: x\r\nBad Header: y\r\n\r\n"),
            100,
            9);

    assertThat(outcome.messages()).isEmpty();
    assertThat(outcome.errors()).containsExactly(HttpParseException.class.getName());
  }

  static Stream<Arguments> malformedRequests() {
    final String host = "Host: x\r\n";
    return Stream.of(
        Arguments.of("request line with two spaces", "GET  / HTTP/1.1\r\n" + host + "\r\n", 400),
        Arguments.of("missing version", "GET /\r\n" + host + "\r\n", 400),
        Arguments.of("garbage version", "GET / HTTP/one\r\n" + host + "\r\n", 400),
        Arguments.of("unsupported version", "GET / HTTP/2.0\r\n" + host + "\r\n", 505),
        Arguments.of("bad method character", "G@T / HTTP/1.1\r\n" + host + "\r\n", 400),
        Arguments.of("relative target", "GET foo HTTP/1.1\r\n" + host + "\r\n", 400),
        Arguments.of("missing host", "GET / HTTP/1.1\r\n\r\n", 400),
        Arguments.of("two hosts", "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", 400),
        Arguments.of("bare LF", "GET / HTTP/1.1\nHost: x\n\n", 400),
        Arguments.of("bare CR", "GET / HTTP/1.1\r\nHost: x\rX: y\r\n\r\n", 400),
        Arguments.of("space before colon", "GET / HTTP/1.1\r\n" + host + "X : y\r\n\r\n", 400),
        Arguments.of("obsolete folding", "GET / HTTP/1.1\r\n" + host + "X: y\r\n z\r\n\r\n", 400),
        Arguments.of("header without colon", "GET / HTTP/1.1\r\n" + host + "nocolon\r\n\r\n", 400),
        Arguments.of("empty header name", "GET / HTTP/1.1\r\n" + host + ": v\r\n\r\n", 400),
        Arguments.of(
            "NUL in header value", "GET / HTTP/1.1\r\n" + host + "X: a\u0000b\r\n\r\n", 400),
        Arguments.of(
            "length and chunked",
            "POST / HTTP/1.1\r\n"
                + host
                + "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
            400),
        Arguments.of(
            "conflicting lengths",
            "POST / HTTP/1.1\r\n" + host + "Content-Length: 1\r\nContent-Length: 2\r\n\r\nab",
            400),
        Arguments.of(
            "non-numeric length",
            "POST / HTTP/1.1\r\n" + host + "Content-Length: abc\r\n\r\n",
            400),
        Arguments.of(
            "signed length", "POST / HTTP/1.1\r\n" + host + "Content-Length: -1\r\n\r\n", 400),
        Arguments.of(
            "unsupported transfer coding",
            "POST / HTTP/1.1\r\n" + host + "Transfer-Encoding: gzip\r\n\r\n",
            501),
        Arguments.of(
            "stacked transfer coding",
            "POST / HTTP/1.1\r\n" + host + "Transfer-Encoding: gzip, chunked\r\n\r\n",
            501),
        Arguments.of(
            "invalid chunk size",
            "POST / HTTP/1.1\r\n" + host + "Transfer-Encoding: chunked\r\n\r\nzz\r\n",
            400),
        Arguments.of(
            "chunk without CRLF",
            "POST / HTTP/1.1\r\n" + host + "Transfer-Encoding: chunked\r\n\r\n3\r\nabcXY0\r\n\r\n",
            400),
        Arguments.of(
            "body over the limit",
            "POST / HTTP/1.1\r\n" + host + "Content-Length: 2000\r\n\r\n",
            413),
        Arguments.of(
            "chunked body over the limit",
            "POST / HTTP/1.1\r\n" + host + "Transfer-Encoding: chunked\r\n\r\n7d1\r\n",
            413),
        Arguments.of(
            "unknown expectation", "POST / HTTP/1.1\r\n" + host + "Expect: magic\r\n\r\n", 417));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("malformedRequests")
  void malformed_requests_are_rejected_with_the_right_status(
      final String description, final String wire, final int status) {
    final HttpLimits limits = HttpLimits.defaults().withMaxBodyBytes(1000);

    final Throwable failure = failureOf(wire, limits);

    assertThat(failure).as(description).isInstanceOf(HttpParseException.class);
    assertThat(((HttpParseException) failure).status()).as(description).isEqualTo(status);
  }

  @Test
  void oversized_start_line_and_headers_are_rejected() {
    final HttpLimits limits = new HttpLimits(100, 300, 3, 1000);

    final Throwable uri = failureOf("GET /" + "a".repeat(200) + " HTTP/1.1\r\n", limits);
    final Throwable endless = failureOf("GET /" + "a".repeat(300), limits);
    final Throwable bigHeader =
        failureOf("GET / HTTP/1.1\r\nHost: x\r\nX: " + "b".repeat(400) + "\r\n\r\n", limits);
    final Throwable manyHeaders =
        failureOf("GET / HTTP/1.1\r\nHost: x\r\nA: 1\r\nB: 2\r\nC: 3\r\n\r\n", limits);

    assertThat(((HttpParseException) uri).status()).isEqualTo(414);
    assertThat(((HttpParseException) endless).status()).isEqualTo(414);
    assertThat(((HttpParseException) bigHeader).status()).isEqualTo(431);
    assertThat(((HttpParseException) manyHeaders).status()).isEqualTo(431);
  }

  @Test
  void expect_continue_triggers_an_interim_response() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(new HttpRequestDecoder(HttpLimits.defaults()));

    channel.writeInbound(
        Buffer.copyOf(
            bytes(
                "POST / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n")));

    assertThat(channel.readOutbound().toString(StandardCharsets.US_ASCII))
        .isEqualTo("HTTP/1.1 100 Continue\r\n\r\n");
    channel.writeInbound(Buffer.copyOf(bytes("ok")));
    assertThat(((HttpRequest) channel.readInbound()).bodyAsString()).isEqualTo("ok");
  }

  @Test
  void leading_blank_lines_before_a_request_are_ignored() {
    final List<HttpRequest> requests = decodeRequests("\r\n\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n");

    assertThat(requests).hasSize(1);
  }

  @Test
  void responses_are_parsed_with_each_framing() {
    final Queue<String> methods = new ConcurrentLinkedQueue<>(List.of("GET", "GET", "HEAD", "GET"));
    final EmbeddedChannel channel =
        new EmbeddedChannel(new HttpResponseDecoder(HttpLimits.defaults(), methods));

    channel.writeInbound(
        Buffer.copyOf(
            bytes(
                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"
                    + "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n"
                    + "HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n"
                    + "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n")));

    final List<HttpResponse> responses = new ArrayList<>();
    channel.inboundMessages().forEach(m -> responses.add((HttpResponse) m));
    assertThat(responses).hasSize(4);
    assertThat(responses.get(0).bodyAsString()).isEqualTo("abc");
    assertThat(responses.get(1).bodyAsString()).isEqualTo("hi");
    assertThat(responses.get(2).body()).isEmpty();
    assertThat(responses.get(3).status()).isEqualTo(204);
  }

  @Test
  void a_response_without_length_ends_with_the_connection() {
    final Queue<String> methods = new ConcurrentLinkedQueue<>(List.of("GET"));
    final EmbeddedChannel channel =
        new EmbeddedChannel(new HttpResponseDecoder(HttpLimits.defaults(), methods));

    channel.writeInbound(Buffer.copyOf(bytes("HTTP/1.1 200 OK\r\n\r\npart one, ")));
    channel.writeInbound(Buffer.copyOf(bytes("part two")));
    assertThat(channel.inboundMessages()).isEmpty();
    channel.disconnect();

    assertThat(((HttpResponse) channel.readInbound()).bodyAsString())
        .isEqualTo("part one, part two");
  }

  @Test
  void a_garbled_status_line_is_rejected() {
    final EmbeddedChannel channel =
        new EmbeddedChannel(
            new HttpResponseDecoder(HttpLimits.defaults(), new ConcurrentLinkedQueue<>()));

    channel.writeInbound(Buffer.copyOf(bytes("NOPE 200 OK\r\n\r\n")));

    assertThat(channel.exceptions()).singleElement().isInstanceOf(HttpParseException.class);
  }

  @Test
  void response_encoding_rejects_header_injection() {
    final HttpResponse evil =
        HttpResponse.text(200, "x").withHeader("X-Test", "value\r\nSet-Cookie: stolen=1");

    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> HttpEncoding.encode(dev.gleipnir.core.buffer.BufferAllocator.HEAP, evil))
        .isInstanceOf(dev.gleipnir.core.GleipnirCodecException.class);
  }

  @Test
  void response_encoding_adds_content_length_and_supports_chunking() {
    final Buffer plain =
        HttpEncoding.encode(
            dev.gleipnir.core.buffer.BufferAllocator.HEAP, HttpResponse.text(200, "hello"));
    final Buffer chunked =
        HttpEncoding.encode(
            dev.gleipnir.core.buffer.BufferAllocator.HEAP,
            HttpResponse.text(200, "hello").chunked());

    assertThat(plain.toString(StandardCharsets.ISO_8859_1))
        .startsWith("HTTP/1.1 200 OK\r\n")
        .contains("Content-Length: 5\r\n")
        .endsWith("\r\n\r\nhello");
    assertThat(chunked.toString(StandardCharsets.ISO_8859_1))
        .doesNotContain("Content-Length")
        .endsWith("\r\n\r\n5\r\nhello\r\n0\r\n\r\n");
  }
}
