package dev.gleipnir.examples.kv;

/** The server answer to a {@link KvRequest}. */
public sealed interface KvResponse {

  record Value(byte[] value) implements KvResponse {}

  record NotFound() implements KvResponse {}

  record Done() implements KvResponse {}

  record Failure(String message) implements KvResponse {}
}
