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
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.ggp.cloud.datastore.DatastoreClients;

/**
 * Cloud Datastore implementation reading and writing legacy {@code MatchData}
 * and {@code AtomKeyFeed} entities in place with zero ETL migration.
 */
public final class DatastoreSpectatorStore implements SpectatorStore {
    public static final String MATCH_KIND = "MatchData";
    public static final String FEED_KIND = "AtomKeyFeed";
    static final String UPDATED_FEED_KEY = "updatedFeed";
    static final int UPDATED_FEED_SHARDS = 8;
    private static final int MAX_TX_ATTEMPTS = 5;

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
        return fromMatchEntity(matchKey, entity);
    }

    @Override
    public void saveMatch(MatchRecord record) {
        datastore.put(buildMatchEntity(record));
    }

    static Optional<MatchRecord> fromMatchEntity(String matchKey, Entity entity) {
        if (entity == null) {
            return Optional.empty();
        }
        String authToken = DatastoreClients.getStringOrDefault(entity, "theAuthToken", "");
        String matchJson = DatastoreClients.getStringOrDefault(entity, "theMatchJSON", "");
        if (matchJson.isBlank()) {
            return Optional.empty();
        }
        Instant lastUpdated = DatastoreClients.getInstant(entity, "lastUpdated").orElse(null);
        boolean completed = entity.contains("isCompleted") && !entity.isNull("isCompleted")
            ? DatastoreClients.getBooleanOrDefault(entity, "isCompleted", false)
            : MatchRecord.parseIsCompleted(matchJson);
        return Optional.of(new MatchRecord(matchKey, authToken, matchJson, lastUpdated, completed));
    }

    private Entity buildMatchEntity(MatchRecord record) {
        Key key = datastore.newKeyFactory().setKind(MATCH_KIND).newKey(record.matchKey());
        Instant updated = record.lastUpdated() != null ? record.lastUpdated() : Instant.now();
        return Entity.newBuilder(key)
            .set("theAuthToken", StringValue.newBuilder(record.authToken()).setExcludeFromIndexes(true).build())
            .set("theMatchJSON", StringValue.newBuilder(record.matchJson()).setExcludeFromIndexes(true).build())
            .set("isCompleted", com.google.cloud.datastore.BooleanValue.newBuilder(record.isCompleted()).setExcludeFromIndexes(true).build())
            .set("lastUpdated", toTimestamp(updated))
            .build();
    }

    @Override
    public <T> T runMatchTransaction(
        String matchKey,
        java.util.function.Function<Optional<MatchRecord>, TransactionOutcome<T>> updater
    ) {
        Key key = datastore.newKeyFactory().setKind(MATCH_KIND).newKey(matchKey);
        for (int attempt = 1; ; attempt++) {
            Transaction tx = datastore.newTransaction();
            try {
                Entity entity = tx.get(key);
                Optional<MatchRecord> existing = fromMatchEntity(matchKey, entity);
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
                if (retryable && attempt < MAX_TX_ATTEMPTS) {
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

    static String shardFeedKey(String feedKey, String matchKey) {
        if (UPDATED_FEED_KEY.equals(feedKey)) {
            int shard = Math.floorMod((matchKey == null ? "" : matchKey).hashCode(), UPDATED_FEED_SHARDS);
            return UPDATED_FEED_KEY + "#" + shard;
        }
        return feedKey;
    }

    @Override
    public Optional<FeedRecord> getFeed(String feedKey) {
        if (feedKey == null || feedKey.isBlank()) {
            return Optional.empty();
        }
        if (UPDATED_FEED_KEY.equals(feedKey)) {
            Key[] keys = new Key[1 + UPDATED_FEED_SHARDS];
            keys[0] = datastore.newKeyFactory().setKind(FEED_KIND).newKey(UPDATED_FEED_KEY);
            for (int i = 0; i < UPDATED_FEED_SHARDS; i++) {
                keys[1 + i] = datastore.newKeyFactory().setKind(FEED_KIND).newKey(UPDATED_FEED_KEY + "#" + i);
            }
            List<Entity> fetched = datastore.fetch(keys);
            List<FeedRecord> records = new ArrayList<>();
            for (Entity entity : fetched) {
                if (entity != null && entity.getKey().hasName()) {
                    records.add(fromFeedEntity(entity.getKey().getName(), entity));
                }
            }
            return mergeFeeds(UPDATED_FEED_KEY, records);
        }
        Key key = datastore.newKeyFactory().setKind(FEED_KIND).newKey(feedKey);
        Entity entity = datastore.get(key);
        if (entity == null) {
            return Optional.empty();
        }
        return Optional.of(fromFeedEntity(feedKey, entity));
    }

    static Optional<FeedRecord> mergeFeeds(String feedKey, List<FeedRecord> shards) {
        if (shards == null || shards.isEmpty()) {
            return Optional.empty();
        }
        Map<String, FeedRecord.FeedEntry> latestByMatch = new LinkedHashMap<>();
        Instant maxUpdated = Instant.EPOCH;
        long totalCount = 0L;
        for (FeedRecord shard : shards) {
            if (shard == null) {
                continue;
            }
            totalCount += shard.count();
            if (shard.lastUpdated() != null && shard.lastUpdated().isAfter(maxUpdated)) {
                maxUpdated = shard.lastUpdated();
            }
            for (FeedRecord.FeedEntry entry : shard.entries()) {
                FeedRecord.FeedEntry prev = latestByMatch.get(entry.matchKey());
                if (prev == null
                    || entry.timestamp().isAfter(prev.timestamp())
                    || (entry.timestamp().equals(prev.timestamp()) && entry.index() > prev.index())) {
                    latestByMatch.put(entry.matchKey(), entry);
                }
            }
        }
        List<FeedRecord.FeedEntry> merged = new ArrayList<>(latestByMatch.values());
        merged.sort(Comparator.comparing(FeedRecord.FeedEntry::timestamp)
            .thenComparingLong(FeedRecord.FeedEntry::index));
        if (merged.size() > FeedRecord.MAX_ENTRIES) {
            merged = new ArrayList<>(merged.subList(merged.size() - FeedRecord.MAX_ENTRIES, merged.size()));
        }
        return Optional.of(new FeedRecord(feedKey, merged, maxUpdated, totalCount));
    }

    @Override
    public void appendFeedEntry(String feedKey, String matchKey, Instant now) {
        String targetKey = shardFeedKey(feedKey, matchKey);
        Key key = datastore.newKeyFactory().setKind(FEED_KIND).newKey(targetKey);
        Instant effectiveNow = now != null ? now : Instant.now();
        for (int attempt = 1; ; attempt++) {
            Transaction tx = datastore.newTransaction();
            try {
                Entity existing = tx.get(key);
                FeedRecord current = existing != null
                    ? fromFeedEntity(targetKey, existing)
                    : new FeedRecord(targetKey, List.of(), effectiveNow, 0L);
                FeedRecord updated = current.withAppended(matchKey, effectiveNow);
                tx.put(toFeedEntity(key, updated));
                tx.commit();
                return;
            } catch (com.google.cloud.datastore.DatastoreException e) {
                if (tx.isActive()) {
                    tx.rollback();
                }
                boolean retryable = e.getCode() == 10 || e.getCode() == 4;
                if (retryable && attempt < MAX_TX_ATTEMPTS) {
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
