package org.ggp.spectator;

/**
 * Runtime configuration for the modernized ggp-spectator service.
 */
public record SpectatorConfig(
    int port,
    String canonicalBaseUrl,
    String pubSubTopic,
    int readRateLimitPerMinute,
    int writeRateLimitPerMinute,
    int trustedProxyHops,
    long maxBodyBytes
) {
    public static final int DEFAULT_PORT = 8080;
    public static final String DEFAULT_CANONICAL_BASE_URL = "https://matches.ggp.org";
    public static final int DEFAULT_READ_RATE_LIMIT_PER_MIN = 1200;
    public static final int DEFAULT_WRITE_RATE_LIMIT_PER_MIN = 600;
    public static final int DEFAULT_TRUSTED_PROXY_HOPS = 1;
    public static final long DEFAULT_MAX_BODY_BYTES = 4L * 1024L * 1024L;

    public static SpectatorConfig fromEnv() {
        int port = parseIntEnv("PORT", DEFAULT_PORT, 1, 65535);
        String canonicalBaseUrl = stripTrailingSlash(
            getEnvOrDefault("GGP_CANONICAL_BASE_URL", DEFAULT_CANONICAL_BASE_URL)
        );
        String pubSubTopic = getEnvOrDefault("GGP_PUBSUB_TOPIC", "").trim();
        int readLimit = parseIntEnv("GGP_READ_RATE_LIMIT_PER_MIN", DEFAULT_READ_RATE_LIMIT_PER_MIN, 1, 100_000);
        int writeLimit = parseIntEnv("GGP_WRITE_RATE_LIMIT_PER_MIN", DEFAULT_WRITE_RATE_LIMIT_PER_MIN, 1, 100_000);
        int trustedHops = parseIntEnv("GGP_TRUSTED_PROXY_HOPS", DEFAULT_TRUSTED_PROXY_HOPS, 1, 10);
        long maxBodyBytes = parseLongEnv("GGP_MAX_BODY_BYTES", DEFAULT_MAX_BODY_BYTES, 1024L, 32L * 1024L * 1024L);
        return new SpectatorConfig(
            port,
            canonicalBaseUrl,
            pubSubTopic,
            readLimit,
            writeLimit,
            trustedHops,
            maxBodyBytes
        );
    }

    private static String getEnvOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return (value == null || value.isBlank()) ? fallback : value.trim();
    }

    private static String stripTrailingSlash(String url) {
        String result = url;
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private static int parseIntEnv(String name, int fallback, int min, int max) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            return Math.max(min, Math.min(max, parsed));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static long parseLongEnv(String name, long fallback, long min, long max) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            return Math.max(min, Math.min(max, parsed));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
