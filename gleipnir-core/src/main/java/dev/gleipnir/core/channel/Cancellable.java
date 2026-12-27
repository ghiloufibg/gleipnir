package dev.gleipnir.core.channel;

/** Handle to a scheduled task. */
@FunctionalInterface
public interface Cancellable {

  void cancel();
}
