package org.ggp.spectator;

import com.google.cloud.Timestamp;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import com.google.cloud.datastore.ListValue;
import com.google.cloud.datastore.LongValue;
import com.google.cloud.datastore.StringValue;
import com.google.cloud.datastore.TimestampValue;
import com.google.cloud.datastore.Transaction;
import com.google.cloud.datastore.Value;
import com.google.cloud.datastore.ValueType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.ggp.cloud.datastore.DatastoreClients;

/**
 * Cloud Datastore implementation reading and writing legacy {@code MatchData}
 * and {@code AtomKeyFeed} entities in place with zero ETL migration.
 */
public final class DatastoreSpectatorStore implements SpectatorStore {
    public static final String MATCH_KIND = "MatchData";
    public static final String FEED_KIND = "AtomKeyFeed";

    private final Datastore datastore;

    public DatastoreSpectatorStore(Datastore datastore) {
        this.datastore = datastore;
    }

    @Override
    public Optional<MatchRecord> getMatch(String matchKey) {
        if (matchKey == null || matchKey.isBlank()) {
            return Optional.empty();
        }
        Key key = datastore.newKeyFactory().setKind(MATCH_KIND).newKey(matchKey);
        Entity entity = datastore.get(key);
        if (entity == null) {
            return Optional.empty();
        }
        String authToken = DatastoreClients.getStringOrDefault(entity, "theAuthToken", "");
        String matchJson = DatastoreClients.getStringOrDefault(entity, "theMatchJSON", "");
        if (matchJson.isBlank()) {
            return Optional.empty();
        }
        Instant lastUpdated = DatastoreClients.getInstant(entity, "lastUpdated").orElse(null);
        return Optional.of(new MatchRecord(matchKey, authToken, matchJson, lastUpdated));
    }

    @Override
    public void saveMatch(MatchRecord record) {
        datastore.put(buildMatchEntity(record));
    }

    private Entity buildMatchEntity(MatchRecord record) {
        Key key = datastore.newKeyFactory().setKind(MATCH_KIND).newKey(record.matchKey());
        Instant updated = record.lastUpdated() != null ? record.lastUpdated() : Instant.now();
        return Entity.newBuilder(key)
            .set("theAuthToken", StringValue.newBuilder(record.authToken()).setExcludeFromIndexes(true).build())
            .set("theMatchJSON", StringValue.newBuilder(record.matchJson()).setExcludeFromIndexes(true).build())
            .set("lastUpdated", toTimestamp(updated))
            .build();
    }

    @Override
    public <T> T runMatchTransaction(
        String matchKey,
        java.util.function.Function<Optional<MatchRecord>, TransactionOutcome<T>> updater
    ) {
        Key key = datastore.newKeyFactory().setKind(MATCH_KIND).newKey(matchKey);
        int maxAttempts = 5;
        for (int attempt = 1; ; attempt++) {
            Transaction tx = datastore.newTransaction();
            try {
                Entity entity = tx.get(key);
                Optional<MatchRecord> existing = Optional.empty();
                if (entity != null) {
                    String authToken = DatastoreClients.getStringOrDefault(entity, "theAuthToken", "");
                    String matchJson = DatastoreClients.getStringOrDefault(entity, "theMatchJSON", "");
                    if (!matchJson.isBlank()) {
                        Instant lastUpdated = DatastoreClients.getInstant(entity, "lastUpdated").orElse(null);
                        existing = Optional.of(new MatchRecord(matchKey, authToken, matchJson, lastUpdated));
                    }
                }
                TransactionOutcome<T> outcome = updater.apply(existing);
                if (outcome.toSave() != null) {
                    tx.put(buildMatchEntity(outcome.toSave()));
                }
                tx.commit();
                return outcome.result();
            } catch (com.google.cloud.datastore.DatastoreException e) {
                if (tx.isActive()) {
                    tx.rollback();
                }
                boolean retryable = e.getCode() == 10 || e.getCode() == 4; // ABORTED or DEADLINE_EXCEEDED
                if (retryable && attempt < maxAttempts) {
                    try {
                        Thread.sleep(25L * attempt);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    continue;
                }
                throw e;
            } finally {
                if (tx.isActive()) {
                    tx.rollback();
                }
            }
        }
    }

    @Override
    public Optional<FeedRecord> getFeed(String feedKey) {
        if (feedKey == null || feedKey.isBlank()) {
            return Optional.empty();
        }
        Key key = datastore.newKeyFactory().setKind(FEED_KIND).newKey(feedKey);
        Entity entity = datastore.get(key);
        if (entity == null) {
            return Optional.empty();
        }
        return Optional.of(fromFeedEntity(feedKey, entity));
    }

    @Override
    public void appendFeedEntry(String feedKey, String matchKey, Instant now) {
        Key key = datastore.newKeyFactory().setKind(FEED_KIND).newKey(feedKey);
        Instant effectiveNow = now != null ? now : Instant.now();
        Transaction tx = datastore.newTransaction();
        try {
            Entity existing = tx.get(key);
            FeedRecord current = existing != null
                ? fromFeedEntity(feedKey, existing)
                : new FeedRecord(feedKey, List.of(), effectiveNow, 0L);
            FeedRecord updated = current.withAppended(matchKey, effectiveNow);
            tx.put(toFeedEntity(key, updated));
            tx.commit();
        } finally {
            if (tx.isActive()) {
                tx.rollback();
            }
        }
    }

    private static FeedRecord fromFeedEntity(String feedKey, Entity entity) {
        List<String> keys = DatastoreClients.getStringList(entity, "recentMatchEntries_Key");
        List<Instant> dates = getInstantList(entity, "recentMatchEntries_Date");
        List<Long> indices = getLongList(entity, "recentMatchEntries_Index");
        Instant lastUpdated = DatastoreClients.getInstant(entity, "lastUpdated").orElse(Instant.EPOCH);
        long count = DatastoreClients.getLongOrDefault(entity, "nCount", keys.size());

        List<FeedRecord.FeedEntry> entries = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            String entryKey = keys.get(i);
            Instant entryDate = i < dates.size() ? dates.get(i) : lastUpdated;
            long entryIndex = i < indices.size() ? indices.get(i) : (i + 1L);
            entries.add(new FeedRecord.FeedEntry(entryKey, entryDate, entryIndex));
        }
        return new FeedRecord(feedKey, entries, lastUpdated, count);
    }

    private static Entity toFeedEntity(Key key, FeedRecord record) {
        List<Value<?>> keyValues = new ArrayList<>(record.entries().size());
        List<Value<?>> dateValues = new ArrayList<>(record.entries().size());
        List<Value<?>> indexValues = new ArrayList<>(record.entries().size());
        for (FeedRecord.FeedEntry entry : record.entries()) {
            keyValues.add(StringValue.of(entry.matchKey()));
            dateValues.add(TimestampValue.of(toTimestamp(entry.timestamp())));
            indexValues.add(LongValue.of(entry.index()));
        }
        return Entity.newBuilder(key)
            .set("recentMatchEntries_Key", ListValue.of(keyValues))
            .set("recentMatchEntries_Date", ListValue.of(dateValues))
            .set("recentMatchEntries_Index", ListValue.of(indexValues))
            .set("lastUpdated", toTimestamp(record.lastUpdated()))
            .set("nCount", record.count())
            .build();
    }

    private static List<Instant> getInstantList(Entity entity, String property) {
        if (!entity.contains(property) || entity.isNull(property)) {
            return List.of();
        }
        Value<?> value = entity.getValue(property);
        if (value.getType() != ValueType.LIST) {
            return List.of();
        }
        List<? extends Value<?>> items = ((ListValue) value).get();
        List<Instant> result = new ArrayList<>(items.size());
        for (Value<?> item : items) {
            if (item.getType() == ValueType.TIMESTAMP) {
                Timestamp ts = (Timestamp) item.get();
                result.add(Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos()));
            } else if (item.getType() == ValueType.LONG) {
                result.add(Instant.ofEpochMilli((Long) item.get()));
            } else {
                result.add(Instant.EPOCH);
            }
        }
        return result;
    }

    private static List<Long> getLongList(Entity entity, String property) {
        if (!entity.contains(property) || entity.isNull(property)) {
            return List.of();
        }
        Value<?> value = entity.getValue(property);
        if (value.getType() != ValueType.LIST) {
            return List.of();
        }
        List<? extends Value<?>> items = ((ListValue) value).get();
        List<Long> result = new ArrayList<>(items.size());
        for (Value<?> item : items) {
            if (item.getType() == ValueType.LONG) {
                result.add((Long) item.get());
            } else if (item.getType() == ValueType.DOUBLE) {
                result.add(((Double) item.get()).longValue());
            } else {
                result.add(0L);
            }
        }
        return result;
    }

    private static Timestamp toTimestamp(Instant instant) {
        Instant safe = instant != null ? instant : Instant.now();
        return Timestamp.ofTimeSecondsAndNanos(safe.getEpochSecond(), safe.getNano());
    }
}
