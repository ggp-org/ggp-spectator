package org.ggp.spectator;

import java.time.Instant;
import java.util.Optional;

/**
 * Persistence abstraction for {@code MatchData} and {@code AtomKeyFeed} records.
 */
public interface SpectatorStore {
    Optional<MatchRecord> getMatch(String matchKey);

    void saveMatch(MatchRecord record);

    Optional<FeedRecord> getFeed(String feedKey);

    void appendFeedEntry(String feedKey, String matchKey, Instant now);
}
