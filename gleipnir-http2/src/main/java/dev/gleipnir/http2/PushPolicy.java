package dev.gleipnir.http2;

import dev.gleipnir.http.HttpRequest;
import dev.gleipnir.http.HttpResponse;
import java.util.List;

/**
 * Decides which resources the server pushes along with a response (RFC 9113 section 8.4). Each path
 * returned is requested from the same handler as a {@code GET} and sent in a promised stream.
 * Pushing happens only for {@code GET} requests, only when the client has not disabled it with
 * {@code SETTINGS_ENABLE_PUSH}, and at most {@value #MAX_PUSHES} resources per response.
 */
@FunctionalInterface
public interface PushPolicy {

  int MAX_PUSHES = 16;

  /**
   * @param request the request being answered
   * @param response the response about to be sent for it
   * @return absolute paths (starting with {@code /}) to push, possibly empty
   */
  List<String> pushesFor(HttpRequest request, HttpResponse response);

  /** Never pushes. */
  static PushPolicy none() {
    return (request, response) -> List.of();
  }
}
