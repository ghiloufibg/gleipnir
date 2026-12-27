package dev.gleipnir.http;

/**
 * Turns a request into a response. On the event-loop transport it runs on the loop thread and must
 * not block; on the virtual-thread transport it may block freely.
 */
@FunctionalInterface
public interface HttpHandler {

  HttpResponse handle(HttpRequest request);
}
