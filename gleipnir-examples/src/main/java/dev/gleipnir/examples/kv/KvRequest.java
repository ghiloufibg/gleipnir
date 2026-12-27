package dev.gleipnir.examples.kv;

/** A command sent to the key-value server. */
public sealed interface KvRequest {

  record Get(String key) implements KvRequest {}

  record Put(String key, byte[] value) implements KvRequest {}

  record Delete(String key) implements KvRequest {}
}
