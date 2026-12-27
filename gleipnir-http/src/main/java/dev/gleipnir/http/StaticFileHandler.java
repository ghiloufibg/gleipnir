package dev.gleipnir.http;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

/**
 * Serves files below a root directory for GET and HEAD. Paths that would leave the root, by {@code
 * ..} segments, encoded separators or symbolic links, are answered with 403. A directory is
 * answered with its {@code index.html}. Files are read fully into memory, so they are limited in
 * size.
 */
public final class StaticFileHandler implements HttpHandler {

  private static final long MAX_FILE_BYTES = 32L * 1024 * 1024;
  private static final Map<String, String> CONTENT_TYPES =
      Map.ofEntries(
          Map.entry("html", "text/html; charset=utf-8"),
          Map.entry("htm", "text/html; charset=utf-8"),
          Map.entry("css", "text/css; charset=utf-8"),
          Map.entry("js", "text/javascript; charset=utf-8"),
          Map.entry("json", "application/json"),
          Map.entry("txt", "text/plain; charset=utf-8"),
          Map.entry("xml", "application/xml"),
          Map.entry("svg", "image/svg+xml"),
          Map.entry("png", "image/png"),
          Map.entry("jpg", "image/jpeg"),
          Map.entry("jpeg", "image/jpeg"),
          Map.entry("gif", "image/gif"),
          Map.entry("ico", "image/x-icon"),
          Map.entry("pdf", "application/pdf"),
          Map.entry("wasm", "application/wasm"));

  private final Path root;

  public StaticFileHandler(final Path root) {
    try {
      this.root = root.toRealPath();
    } catch (final IOException e) {
      throw new IllegalArgumentException("root directory not readable: " + root, e);
    }
  }

  @Override
  public HttpResponse handle(final HttpRequest request) {
    if (!request.method().equals("GET") && !request.method().equals("HEAD")) {
      return HttpResponse.text(405, "method not allowed").withHeader("Allow", "GET, HEAD");
    }
    final String relative = decode(request.path());
    if (relative == null) {
      return HttpResponse.text(400, "bad path");
    }
    if (escapes(relative)) {
      return HttpResponse.text(403, "forbidden");
    }
    try {
      Path file = root.resolve(relative.substring(1)).normalize();
      if (Files.isDirectory(file)) {
        file = file.resolve("index.html");
      }
      final Path real = file.toRealPath();
      if (!real.startsWith(root)) {
        return HttpResponse.text(403, "forbidden");
      }
      if (!Files.isRegularFile(real)) {
        return HttpResponse.text(404, "not found");
      }
      if (Files.size(real) > MAX_FILE_BYTES) {
        return HttpResponse.text(413, "file too large");
      }
      return HttpResponse.ok(Files.readAllBytes(real), contentType(real));
    } catch (final NoSuchFileException e) {
      return HttpResponse.text(404, "not found");
    } catch (final IOException | RuntimeException e) {
      return HttpResponse.text(404, "not found");
    }
  }

  private static String decode(final String path) {
    if (!path.startsWith("/")) {
      return null;
    }
    try {
      final String decoded = URLDecoder.decode(path.replace("+", "%2B"), StandardCharsets.UTF_8);
      return decoded.indexOf('\0') >= 0 ? null : decoded;
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean escapes(final String decodedPath) {
    if (decodedPath.indexOf('\\') >= 0) {
      return true;
    }
    for (final String segment : decodedPath.split("/")) {
      if (segment.equals("..")) {
        return true;
      }
    }
    return false;
  }

  private static String contentType(final Path file) {
    final String name = file.getFileName().toString();
    final int dot = name.lastIndexOf('.');
    final String extension = dot < 0 ? "" : name.substring(dot + 1).toLowerCase(Locale.ROOT);
    return CONTENT_TYPES.getOrDefault(extension, "application/octet-stream");
  }
}
