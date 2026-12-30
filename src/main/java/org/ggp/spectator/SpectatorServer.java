package org.ggp.spectator;

import com.google.cloud.datastore.Datastore;
import io.javalin.Javalin;
import io.javalin.http.Context;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.ggp.cloud.datastore.DatastoreClients;
import org.ggp.cloud.security.RateLimiter;
import org.ggp.cloud.web.SecurityHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Modernized Java 21 / Javalin 6 server for {@code matches.ggp.org} and {@code matchbox.ggp.org}.
 * Preserves plain HTTP compatibility for unmodified {@code ggp-base} MatchPublisher clients.
 */
public final class SpectatorServer {
    private static final Logger LOG = LoggerFactory.getLogger(SpectatorServer.class);
    private static final Set<String> ALLOWED_FEED_KEYS = Set.of("updatedFeed", "completedFeed");

    private final SpectatorConfig config;
    private final SpectatorService service;
    private final RateLimiter readLimiter;
    private final RateLimiter writeLimiter;

    public SpectatorServer(SpectatorConfig config, SpectatorService service) {
        this.config = config;
        this.service = service;
        this.readLimiter = new RateLimiter(config.readRateLimitPerMinute(), Duration.ofMinutes(1));
        this.writeLimiter = new RateLimiter(config.writeRateLimitPerMinute(), Duration.ofMinutes(1));
    }

    public Javalin createApp() {
        Javalin app = Javalin.create(javalinConfig -> {
            javalinConfig.showJavalinBanner = false;
            javalinConfig.http.maxRequestSize = config.maxBodyBytes();
        });

        app.options("/*", ctx -> {
            applyHeaders(ctx, SecurityHeaders.apiDefaults());
            applyHeaders(ctx, SecurityHeaders.publicCorsHeaders());
            ctx.status(204);
        });

        app.get("/health", ctx -> {
            applyDefaultHeaders(ctx);
            ctx.contentType("application/json; charset=utf-8")
                .result("{\"status\":\"ok\",\"service\":\"ggp-spectator\"}");
        });

        app.get("/robots.txt", ctx -> {
            applyDefaultHeaders(ctx);
            ctx.contentType("text/plain; charset=utf-8")
                .result("User-agent: *\nDisallow: /\n");
        });

        app.get("/matches/feeds/{feedFile}", this::handleGetFeed);
        app.get("/matches/{matchKey}/feed.atom", this::handleGetMatchFeed);
        app.get("/matches/{matchKey}", this::handleGetMatch);
        app.get("/matches/{matchKey}/", this::handleGetMatch);
        app.post("/", this::handlePublishMatch);

        app.exception(Exception.class, (e, ctx) -> {
            LOG.error("Unhandled error on {}", ctx.path(), e);
            applyDefaultHeaders(ctx);
            ctx.status(500).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Internal server error\"}");
        });

        return app;
    }

    private void handleGetFeed(Context ctx) {
        applyDefaultHeaders(ctx);
        if (!checkRateLimit(ctx, readLimiter)) {
            return;
        }
        String feedFile = ctx.pathParam("feedFile");
        boolean atom;
        String feedKey;
        if (feedFile.endsWith(".atom")) {
            atom = true;
            feedKey = feedFile.substring(0, feedFile.length() - ".atom".length());
        } else if (feedFile.endsWith(".json")) {
            atom = false;
            feedKey = feedFile.substring(0, feedFile.length() - ".json".length());
        } else {
            ctx.status(400).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Unsupported feed format\"}");
            return;
        }

        if (!ALLOWED_FEED_KEYS.contains(feedKey)) {
            ctx.status(404).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Feed not found\"}");
            return;
        }

        Optional<FeedRecord> feed = service.getFeed(feedKey);
        if (feed.isEmpty()) {
            ctx.status(404).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Feed not found\"}");
            return;
        }

        ctx.header("Cache-Control", "no-cache");
        if (atom) {
            ctx.contentType("application/atom+xml; charset=utf-8")
                .result(feed.get().toAtomFeed(config.canonicalBaseUrl()));
        } else {
            String json = feed.get().toJsonFeed();
            if (json == null) {
                ctx.status(500).contentType("application/json; charset=utf-8")
                    .result("{\"error\":\"Failed to serialize feed\"}");
                return;
            }
            ctx.contentType("application/json; charset=utf-8").result(json);
        }
    }

    private void handleGetMatchFeed(Context ctx) {
        applyDefaultHeaders(ctx);
        if (!checkRateLimit(ctx, readLimiter)) {
            return;
        }
        String matchKey = ctx.pathParam("matchKey");
        Optional<MatchRecord> match = service.getMatch(matchKey);
        if (match.isEmpty()) {
            ctx.status(404).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Match not found\"}");
            return;
        }
        String atomFeed = match.get().toAtomFeed(config.canonicalBaseUrl());
        if (atomFeed == null) {
            ctx.status(500).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Failed to serialize match feed\"}");
            return;
        }
        ctx.header("Cache-Control", match.get().isCompleted() ? "public, max-age=3600" : "no-cache");
        ctx.contentType("application/atom+xml; charset=utf-8").result(atomFeed);
    }

    private void handleGetMatch(Context ctx) {
        applyDefaultHeaders(ctx);
        if (!checkRateLimit(ctx, readLimiter)) {
            return;
        }
        String matchKey = ctx.pathParam("matchKey");
        Optional<MatchRecord> match = service.getMatch(matchKey);
        if (match.isEmpty()) {
            ctx.status(404).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Match not found\"}");
            return;
        }
        ctx.header("Cache-Control", match.get().isCompleted() ? "public, max-age=3600" : "no-cache");
        ctx.contentType("application/json; charset=utf-8").result(match.get().matchJson());
    }

    private void handlePublishMatch(Context ctx) {
        applyDefaultHeaders(ctx);
        if (!checkRateLimit(ctx, writeLimiter)) {
            return;
        }
        String authToken = ctx.formParam("AUTH");
        if (authToken == null) {
            authToken = ctx.queryParam("AUTH");
        }
        String rawData = ctx.formParam("DATA");
        if (rawData == null) {
            rawData = ctx.queryParam("DATA");
        }
        SpectatorService.PublishResult result = service.publishMatch(authToken, rawData);
        if (result.statusCode() == 200) {
            ctx.status(200)
                .contentType("text/plain; charset=utf-8")
                .result(result.matchKey() + "\n");
        } else {
            ctx.status(result.statusCode())
                .contentType("application/json; charset=utf-8")
                .result("{\"error\":\"" + escapeJson(result.errorMessage()) + "\"}");
        }
    }

    private boolean checkRateLimit(Context ctx, RateLimiter limiter) {
        String ip = RateLimiter.extractClientIp(
            ctx.header("X-Forwarded-For"),
            ctx.req().getRemoteAddr(),
            config.trustedProxyHops()
        );
        RateLimiter.Decision decision = limiter.check(ip);
        ctx.header("X-RateLimit-Remaining", String.valueOf(decision.remaining()));
        if (!decision.allowed()) {
            ctx.header("Retry-After", String.valueOf(decision.retryAfterSeconds()));
            ctx.status(429).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Rate limit exceeded\"}");
            return false;
        }
        return true;
    }

    private static void applyDefaultHeaders(Context ctx) {
        applyHeaders(ctx, SecurityHeaders.apiDefaults());
        applyHeaders(ctx, SecurityHeaders.publicCorsHeaders());
        ctx.header("X-Robots-Tag", "noindex, nofollow");
    }

    private static void applyHeaders(Context ctx, Map<String, String> headers) {
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            ctx.header(entry.getKey(), entry.getValue());
        }
    }

    private static String escapeJson(String raw) {
        if (raw == null) {
            return "Request rejected";
        }
        return raw.replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")
            .replace("\r", "\\r");
    }

    public static void main(String[] args) {
        SpectatorConfig config = SpectatorConfig.fromEnv();
        Datastore datastore = DatastoreClients.createDefault();
        SpectatorStore store = new DatastoreSpectatorStore(datastore);
        MatchPublisherHook publisher = PubSubRestPublisher.createOrNoop(config.pubSubTopic());
        SpectatorService service = new SpectatorService(store, publisher, config.canonicalBaseUrl());
        SpectatorServer server = new SpectatorServer(config, service);
        LOG.info("Starting ggp-spectator on port {} (pubsub={})",
            config.port(), config.pubSubTopic().isBlank() ? "disabled" : config.pubSubTopic());
        server.createApp().start(config.port());
    }
}
