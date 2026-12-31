package org.ggp.spectator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.Timestamp;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import external.JSON.JSONArray;
import external.JSON.JSONObject;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class SpectatorHardeningTest {
    private static final class MemorySpectatorStore implements SpectatorStore {
        final Map<String, MatchRecord> matches = new ConcurrentHashMap<>();
        final Map<String, FeedRecord> feeds = new ConcurrentHashMap<>();
        final List<String> feedAppends = new CopyOnWriteArrayList<>();

        @Override
        public Optional<MatchRecord> getMatch(String matchKey) {
            return Optional.ofNullable(matches.get(matchKey));
        }

        @Override
        public void saveMatch(MatchRecord record) {
            matches.put(record.matchKey(), record);
        }

        @Override
        public synchronized <T> T runMatchTransaction(String matchKey, Function<Optional<MatchRecord>, TransactionOutcome<T>> updater) {
            Optional<MatchRecord> existing = Optional.ofNullable(matches.get(matchKey));
            TransactionOutcome<T> out = updater.apply(existing);
            if (out.toSave() != null) {
                matches.put(matchKey, out.toSave());
            }
            return out.result();
        }

        @Override
        public Optional<FeedRecord> getFeed(String feedKey) {
            return Optional.ofNullable(feeds.get(feedKey));
        }

        @Override
        public synchronized void appendFeedEntry(String feedKey, String matchKey, Instant now) {
            feedAppends.add(feedKey + ":" + matchKey);
            FeedRecord current = feeds.getOrDefault(feedKey, new FeedRecord(feedKey, List.of(), now, 0L));
            feeds.put(feedKey, current.withAppended(matchKey, now));
        }
    }

    private static JSONObject sampleMatchJson(long startMs, int steps, boolean completed, String rulesheetHash) throws Exception {
        JSONObject obj = new JSONObject();
        obj.put("matchId", "m-hardening");
        obj.put("randomToken", "tok-123456789012");
        obj.put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/");
        obj.put("startTime", startMs);
        obj.put("startClock", 10);
        obj.put("playClock", 5);
        obj.put("previewClock", -1);
        obj.put("isCompleted", completed);
        obj.put("isAborted", false);
        JSONArray states = new JSONArray();
        JSONArray stateTimes = new JSONArray();
        JSONArray moves = new JSONArray();
        for (int i = 0; i <= steps; i++) {
            states.put("((step " + i + "))");
            stateTimes.put(startMs + (i * 1000L));
            if (i > 0) {
                moves.put(new JSONArray().put("mark").put("noop"));
            }
        }
        obj.put("states", states);
        obj.put("stateTimes", stateTimes);
        obj.put("moves", moves);
        if (rulesheetHash != null) {
            obj.put("gameRulesheetHash", rulesheetHash);
        }
        if (completed) {
            obj.put("goalValues", new JSONArray().put(100).put(0));
        }
        return obj;
    }

    @Test
    void identicalRepublishSkipsSideEffectsAndStaleUpdateIsDiscarded() throws Exception {
        MemorySpectatorStore store = new MemorySpectatorStore();
        AtomicInteger pubsubCount = new AtomicInteger();
        SpectatorService svc = new SpectatorService(store, (url, key, completed) -> pubsubCount.incrementAndGet(), "https://matches.ggp.org");

        long startMs = System.currentTimeMillis();
        String step1 = sampleMatchJson(startMs, 1, false, "sha256-deadbeef").toString();
        SpectatorService.PublishResult r1 = svc.publishMatch("auth-1", step1);
        assertEquals(200, r1.statusCode());
        assertEquals(1, pubsubCount.get());
        int appendsAfterFirst = store.feedAppends.size();

        // Identical republish returns 200 without duplicating feed appends or Pub/Sub events
        SpectatorService.PublishResult rDup = svc.publishMatch("auth-1", step1);
        assertEquals(200, rDup.statusCode());
        assertEquals(r1.matchKey(), rDup.matchKey());
        assertEquals(1, pubsubCount.get());
        assertEquals(appendsAfterFirst, store.feedAppends.size());

        // Forward update to step 2 succeeds and preserves gameRulesheetHash
        String step2 = sampleMatchJson(startMs, 2, true, "sha256-deadbeef").toString();
        SpectatorService.PublishResult r2 = svc.publishMatch("auth-1", step2);
        assertEquals(200, r2.statusCode());
        assertEquals(2, pubsubCount.get());
        assertTrue(store.getMatch(r1.matchKey()).orElseThrow().isCompleted());

        // Out-of-order / stale step 1 update is discarded gracefully (200, no overwrite)
        SpectatorService.PublishResult rStale = svc.publishMatch("auth-1", step1);
        assertEquals(200, rStale.statusCode());
        assertEquals(2, pubsubCount.get());
        assertTrue(store.getMatch(r1.matchKey()).orElseThrow().isCompleted());
    }

    @Test
    void shardedUpdatedFeedMergesDedupesSortsAndSumsCount() {
        Instant t1 = Instant.ofEpochSecond(1_700_000_001L);
        Instant t2 = Instant.ofEpochSecond(1_700_000_002L);
        Instant t3 = Instant.ofEpochSecond(1_700_000_003L);

        FeedRecord legacy = new FeedRecord(
            "updatedFeed",
            List.of(
                new FeedRecord.FeedEntry("m-shared", t1, 1L),
                new FeedRecord.FeedEntry("m-legacy", t1, 2L)
            ),
            t1,
            10L
        );
        FeedRecord shard0 = new FeedRecord(
            "updatedFeed#0",
            List.of(new FeedRecord.FeedEntry("m-shared", t3, 3L)),
            t3,
            5L
        );
        FeedRecord shard1 = new FeedRecord(
            "updatedFeed#1",
            List.of(new FeedRecord.FeedEntry("m-new", t2, 4L)),
            t2,
            7L
        );

        FeedRecord merged = DatastoreSpectatorStore.mergeFeeds("updatedFeed", List.of(legacy, shard0, shard1)).orElseThrow();
        assertEquals(22L, merged.count());
        assertEquals(t3, merged.lastUpdated());
        assertEquals(3, merged.entries().size());
        // Oldest-first internal order -> toJsonFeed reverses to newest-first
        assertEquals("m-legacy", merged.entries().get(0).matchKey());
        assertEquals("m-new", merged.entries().get(1).matchKey());
        assertEquals("m-shared", merged.entries().get(2).matchKey());
        assertTrue(merged.toJsonFeed().startsWith("{\"updatedFeed\":[\"m-shared\",\"m-new\",\"m-legacy\"]}"));
        assertTrue(merged.toAtomFeed("https://matches.ggp.org").contains("m-shared"));

        // Shard routing is deterministic within [0, 8)
        String shardKey = DatastoreSpectatorStore.shardFeedKey("updatedFeed", "m-shared");
        assertTrue(shardKey.matches("updatedFeed#[0-7]"));
        assertEquals("otherFeed", DatastoreSpectatorStore.shardFeedKey("otherFeed", "m-shared"));
    }

    @Test
    void matchRecordCachesIsCompletedAndFallsBackForLegacyEntity() {
        Key key = Key.newBuilder("test-project", DatastoreSpectatorStore.MATCH_KIND, "k1").build();
        Entity legacyComplete = Entity.newBuilder(key)
            .set("theAuthToken", "tok")
            .set("theMatchJSON", "{\"isCompleted\":true}")
            .set("lastUpdated", Timestamp.ofTimeSecondsAndNanos(100, 0))
            .build();
        assertTrue(DatastoreSpectatorStore.fromMatchEntity("k1", legacyComplete).orElseThrow().isCompleted());

        Entity explicitIncomplete = Entity.newBuilder(key)
            .set("theAuthToken", "tok")
            .set("theMatchJSON", "{\"isCompleted\":true}")
            .set("isCompleted", false)
            .set("lastUpdated", Timestamp.ofTimeSecondsAndNanos(100, 0))
            .build();
        assertFalse(DatastoreSpectatorStore.fromMatchEntity("k1", explicitIncomplete).orElseThrow().isCompleted());
    }
}
