package org.ggp.spectator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import external.JSON.JSONArray;
import external.JSON.JSONObject;
import io.javalin.Javalin;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SpectatorServerTest {
    private InMemoryStore store;
    private List<PublishedEvent> publishedEvents;
    private Javalin app;
    private String baseUrl;
    private HttpClient client;

    private record PublishedEvent(String matchUrl, String matchKey, boolean isCompleted) {}

    private static final class InMemoryStore implements SpectatorStore {
        private final Map<String, MatchRecord> matches = new ConcurrentHashMap<>();
        private final Map<String, FeedRecord> feeds = new ConcurrentHashMap<>();

        @Override
        public Optional<MatchRecord> getMatch(String matchKey) {
            return Optional.ofNullable(matches.get(matchKey));
        }

        @Override
        public void saveMatch(MatchRecord record) {
            matches.put(record.matchKey(), record);
        }

        @Override
        public Optional<FeedRecord> getFeed(String feedKey) {
            return Optional.ofNullable(feeds.get(feedKey));
        }

        @Override
        public void appendFeedEntry(String feedKey, String matchKey, Instant now) {
            feeds.compute(feedKey, (k, existing) -> {
                FeedRecord current = existing != null
                    ? existing
                    : new FeedRecord(feedKey, List.of(), now, 0L);
                return current.withAppended(matchKey, now);
            });
        }
    }

    @BeforeEach
    void setUp() {
        store = new InMemoryStore();
        publishedEvents = new ArrayList<>();
        SpectatorConfig config = new SpectatorConfig(
            0,
            "https://matches.ggp.org",
            "",
            1000,
            1000,
            1,
            4L * 1024L * 1024L
        );
        MatchPublisherHook hook = (url, key, completed) ->
            publishedEvents.add(new PublishedEvent(url, key, completed));
        SpectatorService service = new SpectatorService(store, hook, config.canonicalBaseUrl());
        app = new SpectatorServer(config, service).createApp().start(0);
        baseUrl = "http://127.0.0.1:" + app.port();
        client = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (app != null) {
            app.stop();
        }
    }

    @Test
    void healthReturnsOkAndFixedCorsHeader() throws Exception {
        HttpResponse<String> resp = get("/health");
        assertEquals(200, resp.statusCode());
        assertTrue(resp.body().contains("\"status\":\"ok\""));
        assertTrue(resp.body().contains("\"service\":\"ggp-spectator\""));
        assertEquals("86400", resp.headers().firstValue("Access-Control-Max-Age").orElse(""));
        assertEquals("nosniff", resp.headers().firstValue("X-Content-Type-Options").orElse(""));
    }

    @Test
    void createFetchUpdateCompleteAndStaleHandling() throws Exception {
        long now = System.currentTimeMillis();
        JSONObject initialHttp = new JSONObject()
            .put("matchId", "ttt_http_1")
            .put("startTime", now - 5000)
            .put("randomToken", "token1234567890")
            .put("startClock", 10)
            .put("playClock", 5)
            .put("gameMetaURL", "http://games.ggp.org/base/games/ticTacToe/v0/")
            .put("states", new JSONArray().put("( ( cell 1 1 b ) ( control x ) )"))
            .put("moves", new JSONArray())
            .put("stateTimes", new JSONArray().put(now - 4000));

        HttpResponse<String> createResp = postForm("secret-auth-1", initialHttp.toString());
        assertEquals(200, createResp.statusCode());
        String matchKey = createResp.body().trim();
        assertEquals(MatchValidation.computeMatchKey(initialHttp, 0), matchKey);
        assertEquals(1, publishedEvents.size());
        assertFalse(publishedEvents.get(0).isCompleted());
        assertEquals("https://matches.ggp.org/matches/" + matchKey + "/", publishedEvents.get(0).matchUrl());

        // Also accept https:// gameMetaURL
        JSONObject initialHttps = new JSONObject()
            .put("matchId", "ttt_https_2")
            .put("startTime", now - 5000)
            .put("randomToken", "token0987654321")
            .put("startClock", 10)
            .put("playClock", 5)
            .put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .put("states", new JSONArray().put("( ( cell 1 1 b ) ( control x ) )"))
            .put("moves", new JSONArray())
            .put("stateTimes", new JSONArray().put(now - 4000));
        HttpResponse<String> createHttpsResp = postForm("secret-auth-2", initialHttps.toString());
        assertEquals(200, createHttpsResp.statusCode());

        // Verify GET match JSON and Atom feeds
        HttpResponse<String> matchResp = get("/matches/" + matchKey + "/");
        assertEquals(200, matchResp.statusCode());
        assertTrue(matchResp.body().contains("ttt_http_1"));

        HttpResponse<String> matchFeed = get("/matches/" + matchKey + "/feed.atom");
        assertEquals(200, matchFeed.statusCode());
        assertTrue(matchFeed.headers().firstValue("Content-Type").orElse("").contains("application/atom+xml"));
        assertTrue(matchFeed.body().contains("<feed xmlns=\"http://www.w3.org/2005/Atom\">"));

        HttpResponse<String> updatedJson = get("/matches/feeds/updatedFeed.json");
        assertEquals(200, updatedJson.statusCode());
        assertTrue(updatedJson.body().contains(matchKey));

        HttpResponse<String> updatedAtom = get("/matches/feeds/updatedFeed.atom");
        assertEquals(200, updatedAtom.statusCode());
        assertTrue(updatedAtom.body().contains(matchKey));

        // Update with wrong AUTH -> 403
        JSONObject updated = new JSONObject(initialHttp.toString());
        updated.getJSONArray("states").put("( ( cell 1 1 x ) ( control o ) )");
        updated.getJSONArray("moves").put(new JSONArray().put("( mark 1 1 )").put("noop"));
        updated.getJSONArray("stateTimes").put(now - 2000);
        updated.put("isCompleted", true);
        updated.put("goalValues", new JSONArray().put(100).put(0));

        HttpResponse<String> badAuthResp = postForm("wrong-auth", updated.toString());
        assertEquals(403, badAuthResp.statusCode());

        // Update with matching AUTH -> 200 + completedFeed updated + hook notified
        HttpResponse<String> updateResp = postForm("secret-auth-1", updated.toString());
        assertEquals(200, updateResp.statusCode());
        assertEquals(matchKey, updateResp.body().trim());
        assertTrue(publishedEvents.get(publishedEvents.size() - 1).isCompleted());

        HttpResponse<String> completedJson = get("/matches/feeds/completedFeed.json");
        assertEquals(200, completedJson.statusCode());
        assertTrue(completedJson.body().contains(matchKey));

        // Stale update (fewer states) -> 200 without overwriting completed match
        HttpResponse<String> staleResp = postForm("secret-auth-1", initialHttp.toString());
        assertEquals(200, staleResp.statusCode());
        assertEquals(matchKey, staleResp.body().trim());
        HttpResponse<String> afterStale = get("/matches/" + matchKey + "/");
        assertTrue(afterStale.body().contains("\"isCompleted\":true"));
        assertTrue(afterStale.body().contains("( mark 1 1 )"));
    }

    @Test
    void rejectsDisallowedRepositoryAndMalformedJsonWith400() throws Exception {
        long now = System.currentTimeMillis();
        JSONObject evilHost = new JSONObject()
            .put("matchId", "evil_1")
            .put("startTime", now - 1000)
            .put("randomToken", "token1234567890")
            .put("startClock", 10)
            .put("playClock", 5)
            .put("gameMetaURL", "http://evil.example/base/games/x/v0/")
            .put("states", new JSONArray().put("( ( init ) )"))
            .put("moves", new JSONArray())
            .put("stateTimes", new JSONArray().put(now - 500));
        assertEquals(400, postForm("auth-1", evilHost.toString()).statusCode());

        JSONObject traversal = new JSONObject(evilHost.toString())
            .put("gameMetaURL", "https://games.ggp.org/base/../secret/v0/");
        assertEquals(400, postForm("auth-1", traversal.toString()).statusCode());

        HttpResponse<String> badJson = postForm("auth-1", "not-json");
        assertEquals(400, badJson.statusCode());
        assertTrue(badJson.body().contains("\"error\""));
    }

    @Test
    void legacyInternalRoutesReturn404() throws Exception {
        HttpRequest pingReq = HttpRequest.newBuilder(URI.create(baseUrl + "/tasks/ping_hub"))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build();
        assertEquals(404, client.send(pingReq, HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(404, get("/mapreduce/").statusCode());
        assertEquals(404, get("/cron/cleanup").statusCode());

        HttpResponse<String> robots = get("/robots.txt");
        assertEquals(200, robots.statusCode());
        assertTrue(robots.body().contains("Disallow: /"));
        assertEquals("noindex, nofollow", robots.headers().firstValue("X-Robots-Tag").orElse(""));
    }

    @Test
    void acceptsLegacyA0AndModernA1SignedMatchesAndRejectsTamperedA1() throws Exception {
        long now = System.currentTimeMillis();
        var kp = org.ggp.base.util.crypto.BaseCryptography.generateKeys();

        JSONObject a0 = new JSONObject()
            .put("matchId", "ttt_signed_a0")
            .put("startTime", now - 5000)
            .put("randomToken", "token-a0-1234567890")
            .put("startClock", 10)
            .put("playClock", 5)
            .put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .put("states", new JSONArray().put("( ( cell 1 1 b ) ( control x ) )"))
            .put("moves", new JSONArray())
            .put("stateTimes", new JSONArray().put(now - 4000));
        org.ggp.base.util.crypto.SignableJSON.signJSON(a0, kp.thePublicKey, kp.thePrivateKey);
        assertEquals(200, postForm("auth-a0", a0.toString()).statusCode());

        JSONObject a1 = new JSONObject()
            .put("matchId", "ttt_signed_a1")
            .put("startTime", now - 5000)
            .put("randomToken", "token-a1-1234567890")
            .put("startClock", 10)
            .put("playClock", 5)
            .put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .put("states", new JSONArray().put("( ( cell 1 1 b ) ( control x ) )"))
            .put("moves", new JSONArray())
            .put("stateTimes", new JSONArray().put(now - 4000));
        org.ggp.cloud.security.MatchSignatures.signJson(a1, kp.thePublicKey, kp.thePrivateKey);
        assertTrue(a1.getString("matchHostSignature").startsWith("A1"));
        assertEquals(200, postForm("auth-a1", a1.toString()).statusCode());

        JSONObject tampered = new JSONObject(a1.toString());
        tampered.put("startClock", 99);
        assertEquals(400, postForm("auth-a1", tampered.toString()).statusCode());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postForm(String auth, String data) throws Exception {
        String body = "AUTH=" + URLEncoder.encode(auth, StandardCharsets.UTF_8)
            + "&DATA=" + URLEncoder.encode(data, StandardCharsets.UTF_8);
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/"))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }
}
