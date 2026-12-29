package org.ggp.spectator;

/**
 * Callback invoked after a match update is persisted.
 */
@FunctionalInterface
public interface MatchPublisherHook {
    void publishMatchEvent(String matchUrl, String matchKey, boolean isCompleted);

    static MatchPublisherHook noop() {
        return (matchUrl, matchKey, isCompleted) -> {};
    }
}
