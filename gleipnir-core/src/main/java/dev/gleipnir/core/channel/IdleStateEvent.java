package dev.gleipnir.core.channel;

/** User event fired by {@link IdleStateHandler}. */
public record IdleStateEvent(IdleState state) {}
