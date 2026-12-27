package dev.gleipnir.core.channel;

/** A typed key for per-channel attributes. Keys are compared by identity. */
public final class AttributeKey<T> {

  private final String name;

  private AttributeKey(final String name) {
    this.name = name;
  }

  public static <T> AttributeKey<T> of(final String name) {
    return new AttributeKey<>(name);
  }

  public String name() {
    return name;
  }

  @Override
  public String toString() {
    return "AttributeKey(" + name + ")";
  }
}
