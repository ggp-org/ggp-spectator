package org.ggp.spectator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.ggp.base.util.crypto.BaseCryptography;
import org.ggp.base.util.crypto.SignableJSON;
import org.ggp.base.util.game.Game;
import org.ggp.base.util.gdl.factory.GdlFactory;
import org.ggp.base.util.match.Match;
import org.ggp.base.util.match.MatchPublisher;
import org.ggp.base.util.statemachine.Move;
import org.ggp.base.util.statemachine.implementation.prover.ProverStateMachine;
import org.ggp.cloud.security.MatchSignatures;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Replay & backwards-compatibility tests exercising unmodified ggp-base MatchPublisher,
 * Match, and SignableJSON against SpectatorServer (matches.ggp.org / matchbox.ggp.org).
 */
class ProtocolCompatibilityTest {
    private static final String MINI_RULESHEET = """
        (role xplayer)
        (role oplayer)
        (init (cell 1 1 b))
        (<= (legal xplayer (mark 1 1)) (true (cell 1 1 b)))
        (<= (legal oplayer noop) (true (cell 1 1 b)))
        (<= (next (cell 1 1 x)) (does xplayer (mark 1 1)))
        (<= terminal (true (cell 1 1 x)))
        (goal xplayer 100)
        (goal oplayer 0)
        """;

    private InMemoryStore store;
    private Javalin app;
    private String baseUrl;
    private HttpClient client;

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
        SpectatorConfig config = new SpectatorConfig(
            0,
            "https://matches.ggp.org",
            "",
            SpectatorConfig.DEFAULT_READ_RATE_LIMIT_PER_MIN,
            SpectatorConfig.DEFAULT_WRITE_RATE_LIMIT_PER_MIN,
            1,
            SpectatorConfig.DEFAULT_MAX_BODY_BYTES
        );
        SpectatorService service = new SpectatorService(store, (url, key, done) -> {}, config.canonicalBaseUrl());
        app = new SpectatorServer(config, service).createApp().start(0);
        baseUrl = "http://127.0.0.1:" + app.port();
        client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    }

    @AfterEach
    void tearDown() {
        if (app != null) {
            app.stop();
        }
    }

    private static Match buildSampleMatch(String matchId, boolean complete) throws Exception {
        JSONObject serialized = new JSONObject();
        serialized.put("theKey", "mini");
        serialized.put("theName", "Mini");
        serialized.put("theRepositoryURL", "http://games.ggp.org/base/games/mini/v0/");
        serialized.put("theRulesheet", Game.preprocessRulesheet(MINI_RULESHEET));
        Game game = Game.loadFromJSON(serialized.toString());
        Match match = new Match(matchId, -1, 10, 10, game, "replay_tournament");
        match.setPlayerNamesFromHost(List.of("LegacyBotA", "LegacyBotB"));
        ProverStateMachine sm = new ProverStateMachine();
        sm.initialize(game.getRules());
        var s0 = sm.getInitialState();
        match.appendState(s0.getContents());
        match.appendErrors(new ArrayList<>(Collections.nCopies(2, "")));
        if (complete) {
            List<Move> moves = List.of(
                sm.getMoveFromTerm(GdlFactory.createTerm("(mark 1 1)")),
                sm.getMoveFromTerm(GdlFactory.createTerm("noop"))
            );
            var s1 = sm.getNextState(s0, moves);
            match.appendMoves2(moves);
            match.appendState(s1.getContents());
            match.appendErrors(new ArrayList<>(Collections.nCopies(2, "")));
            match.markCompleted(sm.getGoals(s1));
        }
        return match;
    }

    @Test
    void unmodifiedGgpBaseMatchPublisherPublishesUnsignedAndA0SignedMatchesOverPlainHttp() throws Exception {
        // 1. Unsigned match published directly via unmodified ggp-base MatchPublisher
        Match step0 = buildSampleMatch("legacy.unsigned.1", false);
        String key0 = MatchPublisher.publishToSpectatorServer(baseUrl + "/", step0);
        assertNotNull(key0);
        assertEquals(40, key0.length(), "Expected deterministic 40-char SHA-1 match key");

        // Advance match and re-publish (forward-only update)
        Match step1 = buildSampleMatch("legacy.unsigned.1", true);
        // Preserve same matchId + startTime + randomToken by mutating step0 directly
        ProverStateMachine sm = new ProverStateMachine();
        sm.initialize(step0.getGame().getRules());
        List<Move> moves = List.of(
            sm.getMoveFromTerm(GdlFactory.createTerm("(mark 1 1)")),
            sm.getMoveFromTerm(GdlFactory.createTerm("noop"))
        );
        var s1 = sm.getNextState(sm.getInitialState(), moves);
        step0.appendMoves2(moves);
        step0.appendState(s1.getContents());
        step0.appendErrors(new ArrayList<>(Collections.nCopies(2, "")));
        step0.markCompleted(sm.getGoals(s1));

        String key1 = MatchPublisher.publishToSpectatorServer(baseUrl + "/", step0);
        assertEquals(key0, key1, "Updated match must keep identical spectator match key");

        // Read back over plain HTTP and parse with unmodified ggp-base Match
        HttpResponse<String> getResp = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/matches/" + key0 + "/")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, getResp.statusCode());
        assertNull(
            getResp.headers().firstValue("Strict-Transport-Security").orElse(null),
            "Must never emit HSTS on matches.ggp.org / matchbox.ggp.org"
        );
        Match reloaded = new Match(getResp.body(), step0.getGame(), null);
        assertEquals("legacy.unsigned.1", reloaded.getMatchId());
        assertTrue(reloaded.isCompleted());
        assertEquals(List.of(100, 0), reloaded.getGoalValues());

        // 2. Legacy A0 (RSA-SHA1) signed match via unmodified ggp-base SignableJSON + MatchPublisher
        BaseCryptography.EncodedKeyPair kp = BaseCryptography.generateKeys();
        Match signed = buildSampleMatch("legacy.a0.1", true);
        signed.setCryptographicKeys(kp);
        String a0Key = MatchPublisher.publishToSpectatorServer(baseUrl + "/", signed);
        assertEquals(40, a0Key.length());

        HttpResponse<String> a0Get = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/matches/" + a0Key + "/")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, a0Get.statusCode());
        JSONObject a0Json = new JSONObject(a0Get.body());
        assertTrue(SignableJSON.isSignedJSON(a0Json));
        assertTrue(SignableJSON.verifySignedJSON(a0Json), "A0 signed match must stay verifiable by ggp-base SignableJSON");
        assertTrue(MatchSignatures.verifySignedJson(a0Json), "A0 signed match must be verifiable by MatchSignatures");

        // 3. Modern A1 (RSA-SHA256) signed match (Tiltyard format) accepted and readable by ggp-base Match
        Match modern = buildSampleMatch("tiltyard.a1.1", true);
        JSONObject a1Json = new JSONObject(modern.toJSON());
        MatchSignatures.signJson(a1Json, kp.thePublicKey, kp.thePrivateKey);
        assertTrue(a1Json.getString("matchHostSignature").startsWith("A1"));
        String a1Key = MatchPublisher.performPOST(baseUrl + "/", "modern-auth-token", a1Json.toString());
        assertEquals(40, a1Key.length());

        HttpResponse<String> a1Get = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/matches/" + a1Key + "/")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, a1Get.statusCode());
        assertTrue(MatchSignatures.verifySignedJson(new JSONObject(a1Get.body())));
        Match parsedA1 = new Match(a1Get.body(), modern.getGame(), null);
        assertTrue(parsedA1.isCompleted());
        assertEquals(List.of(100, 0), parsedA1.getGoalValues());
        assertFalse(step1.getMatchId().isBlank());
    }

    @Test
    void supportsLegacyQueryStringPublishAndRapidHostWriteBursts() throws Exception {
        Match match = buildSampleMatch("legacy.query.1", true);
        String queryUrl = baseUrl + "/?AUTH=" + URLEncoder.encode("query-auth", StandardCharsets.UTF_8)
            + "&DATA=" + URLEncoder.encode(match.toJSON(), StandardCharsets.UTF_8);
        HttpResponse<String> queryResp = client.send(
            HttpRequest.newBuilder(URI.create(queryUrl))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, queryResp.statusCode(), "POST / with query params must stay supported");
        assertEquals(40, queryResp.body().trim().length());

        // Rapid multi-match host burst (>60 writes/min) must not hit 429 with default config.
        Match burstMatch = buildSampleMatch("legacy.burst.1", true);
        String form = "AUTH=" + URLEncoder.encode("burst-auth", StandardCharsets.UTF_8)
            + "&DATA=" + URLEncoder.encode(burstMatch.toJSON(), StandardCharsets.UTF_8);
        for (int i = 0; i < 80; i++) {
            HttpResponse<String> resp = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(form))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, resp.statusCode(), "Write burst throttled at request " + i);
        }
    }
}
