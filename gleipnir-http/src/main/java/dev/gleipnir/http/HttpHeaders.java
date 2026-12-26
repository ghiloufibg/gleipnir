package dev.gleipnir.http;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** An immutable, ordered list of header fields with case-insensitive lookup. */
public record HttpHeaders(List<Header> entries) {

  /** One header field. Names keep the case they were given. */
  public record Header(String name, String value) {}

  private static final HttpHeaders EMPTY = new HttpHeaders(List.of());

  public HttpHeaders {
    entries = List.copyOf(entries);
  }

  public static HttpHeaders empty() {
    return EMPTY;
  }

  /** Builds headers from alternating names and values. */
  public static HttpHeaders of(final String... namesAndValues) {
    if (namesAndValues.length % 2 != 0) {
      throw new IllegalArgumentException("names and values must come in pairs");
    }
    final List<Header> list = new ArrayList<>();
    for (int i = 0; i < namesAndValues.length; i += 2) {
      list.add(new Header(namesAndValues[i], namesAndValues[i + 1]));
    }
    return new HttpHeaders(list);
  }

  /** The first value of the header, or null. */
  public String get(final String name) {
    for (final Header header : entries) {
      if (header.name().equalsIgnoreCase(name)) {
        return header.value();
      }
    }
    return null;
  }

  public List<String> getAll(final String name) {
    final List<String> values = new ArrayList<>();
    for (final Header header : entries) {
      if (header.name().equalsIgnoreCase(name)) {
        values.add(header.value());
      }
    }
    return values;
  }

  public boolean contains(final String name) {
    return get(name) != null;
  }

  /** True if a comma-separated header contains {@code token}, ignoring case. */
  public boolean hasToken(final String name, final String token) {
    for (final String value : getAll(name)) {
      for (final String part : value.split(",")) {
        if (part.trim().toLowerCase(Locale.ROOT).equals(token.toLowerCase(Locale.ROOT))) {
          return true;
        }
      }
    }
    return false;
  }

  /** A copy with the header appended. */
  public HttpHeaders add(final String name, final String value) {
    final List<Header> list = new ArrayList<>(entries);
    list.add(new Header(name, value));
    return new HttpHeaders(list);
  }

  /** A copy in which every header of that name is replaced by this single value. */
  public HttpHeaders set(final String name, final String value) {
    return remove(name).add(name, value);
  }

  public HttpHeaders remove(final String name) {
    final List<Header> list = new ArrayList<>();
    for (final Header header : entries) {
      if (!header.name().equalsIgnoreCase(name)) {
        list.add(header);
      }
    }
    return new HttpHeaders(list);
  }
}
