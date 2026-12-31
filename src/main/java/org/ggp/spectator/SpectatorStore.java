package org.ggp.spectator;

import java.time.Instant;
import java.util.Optional;
import java.util.function.Function;

/**
 * Persistence abstraction for {@code MatchData} and {@code AtomKeyFeed} records.
 */
public interface SpectatorStore {
    Optional<MatchRecord> getMatch(String matchKey);

    void saveMatch(MatchRecord record);

    /**
     * Atomically reads the current match (if any), lets {@code updater} return a new record
     * to persist (or {@code null} to leave storage untouched), and commits.
     * Implementations backed by Datastore run this inside a transaction with contention retry.
     */
    default <T> T runMatchTransaction(String matchKey, Function<Optional<MatchRecord>, TransactionOutcome<T>> updater) {
        synchronized (this) {
            TransactionOutcome<T> outcome = updater.apply(getMatch(matchKey));
            if (outcome.toSave() != null) {
                saveMatch(outcome.toSave());
            }
            return outcome.result();
        }
    }

    record TransactionOutcome<T>(MatchRecord toSave, T result) {}

    Optional<FeedRecord> getFeed(String feedKey);

    void appendFeedEntry(String feedKey, String matchKey, Instant now);
}
