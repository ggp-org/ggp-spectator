package org.ggp.spectator;

import external.JSON.JSONException;
import external.JSON.JSONObject;
import java.time.Instant;
import java.util.Optional;
import org.ggp.cloud.security.CryptoTokens;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Core spectator publishing logic preserving legacy match keys, auth tokens,
 * forward-only update checks, and Atom/JSON recent feeds.
 */
public final class SpectatorService {
    private static final Logger LOG = LoggerFactory.getLogger(SpectatorService.class);
    private static final int MAX_AUTH_TOKEN_LENGTH = 256;
    private static final int MAX_KEY_ATTEMPTS = 100;

    public record PublishResult(int statusCode, String matchKey, String errorMessage) {
        public static PublishResult ok(String matchKey) {
            return new PublishResult(200, matchKey, null);
        }

        public static PublishResult error(int statusCode, String message) {
            return new PublishResult(statusCode, null, message);
        }
    }

    private final SpectatorStore store;
    private final MatchPublisherHook publisherHook;
    private final String canonicalBaseUrl;

    public SpectatorService(SpectatorStore store, MatchPublisherHook publisherHook, String canonicalBaseUrl) {
        this.store = store;
        this.publisherHook = publisherHook;
        this.canonicalBaseUrl = canonicalBaseUrl;
    }

    public Optional<MatchRecord> getMatch(String matchKey) {
        return store.getMatch(matchKey);
    }

    public Optional<FeedRecord> getFeed(String feedKey) {
        return store.getFeed(feedKey);
    }

    public PublishResult publishMatch(String authToken, String rawData) {
        if (authToken == null || authToken.isBlank() || authToken.length() > MAX_AUTH_TOKEN_LENGTH) {
            return PublishResult.error(400, "Missing or invalid AUTH parameter.");
        }
        if (rawData == null || rawData.isBlank()) {
            return PublishResult.error(400, "Missing DATA parameter.");
        }

        JSONObject newMatchJson;
        try {
            newMatchJson = new JSONObject(rawData);
        } catch (JSONException e) {
            return PublishResult.error(400, "Invalid JSON in DATA parameter.");
        }

        try {
            MatchValidation.validateGameMetaUrl(newMatchJson.optString("gameMetaURL", ""));
        } catch (MatchValidation.ValidationException e) {
            return PublishResult.error(400, e.getMessage());
        }

        String normalizedNewJson = newMatchJson.toString();
        String targetKey = null;
        boolean foundExisting = false;
        for (int attempt = 0; attempt < MAX_KEY_ATTEMPTS; attempt++) {
            String candidateKey = MatchValidation.computeMatchKey(newMatchJson, attempt);
            if (candidateKey.isEmpty()) {
                return PublishResult.error(400, "Missing required fields for match key derivation.");
            }
            Optional<MatchRecord> found = store.getMatch(candidateKey);
            if (found.isEmpty()) {
                targetKey = candidateKey;
                break;
            }
            if (isSameMatchIdentity(found.get(), newMatchJson)) {
                targetKey = candidateKey;
                foundExisting = true;
                break;
            }
        }
        if (targetKey == null) {
            return PublishResult.error(400, "Unable to allocate unique match key.");
        }

        final String finalKey = targetKey;
        final Instant now = Instant.now();
        record TxDecision(PublishResult response, boolean didPersist) {}

        TxDecision decision = store.runMatchTransaction(finalKey, currentOpt -> {
            if (currentOpt.isPresent()) {
                MatchRecord existing = currentOpt.get();
                if (!isSameMatchIdentity(existing, newMatchJson)) {
                    return new SpectatorStore.TransactionOutcome<>(
                        null,
                        new TxDecision(PublishResult.error(409, "Match key collision detected; retry publish."), false)
                    );
                }
                if (!CryptoTokens.matches(existing.authToken(), authToken)) {
                    return new SpectatorStore.TransactionOutcome<>(
                        null,
                        new TxDecision(PublishResult.error(403, "Unauthorized auth token used to update match."), false)
                    );
                }
                // Identical republish: preserve 200 response without duplicating feed entries or Pub/Sub events.
                if (normalizedNewJson.equals(existing.matchJson())) {
                    return new SpectatorStore.TransactionOutcome<>(
                        null,
                        new TxDecision(PublishResult.ok(finalKey), false)
                    );
                }
                try {
                    JSONObject oldMatchJson = existing.parseMatchJson();
                    MatchValidation.performInternalConsistencyChecks(newMatchJson);
                    MatchValidation.performUpdateInvariantValidationChecks(oldMatchJson, newMatchJson);
                    try {
                        MatchValidation.performUpdateForwardValidationChecks(oldMatchJson, newMatchJson);
                    } catch (MatchValidation.ValidationException mve) {
                        // Preserve legacy behavior: discard stale/out-of-order updates gracefully.
                        LOG.warn("Discarding stale/non-forward update for match {}: {}", finalKey, mve.getMessage());
                        return new SpectatorStore.TransactionOutcome<>(
                            null,
                            new TxDecision(PublishResult.ok(finalKey), false)
                        );
                    }
                } catch (MatchValidation.ValidationException | JSONException e) {
                    return new SpectatorStore.TransactionOutcome<>(
                        null,
                        new TxDecision(PublishResult.error(400, e.getMessage()), false)
                    );
                }
            } else {
                try {
                    MatchValidation.performCreationValidationChecks(newMatchJson);
                    MatchValidation.performInternalConsistencyChecks(newMatchJson);
                } catch (MatchValidation.ValidationException e) {
                    return new SpectatorStore.TransactionOutcome<>(
                        null,
                        new TxDecision(PublishResult.error(400, e.getMessage()), false)
                    );
                }
            }

            MatchRecord saved = new MatchRecord(finalKey, authToken, normalizedNewJson, now);
            return new SpectatorStore.TransactionOutcome<>(
                saved,
                new TxDecision(PublishResult.ok(finalKey), true)
            );
        });

        if (!decision.didPersist()) {
            return decision.response();
        }

        boolean isCompleted = newMatchJson.optBoolean("isCompleted", false);
        try {
            store.appendFeedEntry("updatedFeed", finalKey, now);
            if (isCompleted) {
                store.appendFeedEntry("completedFeed", finalKey, now);
            }
        } catch (Exception e) {
            LOG.warn("Failed to update AtomKeyFeed for match {}: {}", finalKey, e.getMessage());
        }

        String canonicalMatchUrl = canonicalBaseUrl + "/matches/" + finalKey + "/";
        publisherHook.publishMatchEvent(canonicalMatchUrl, finalKey, isCompleted);

        return decision.response();
    }

    private static boolean isSameMatchIdentity(MatchRecord existing, JSONObject incoming) {
        try {
            JSONObject oldJson = existing.parseMatchJson();
            if (!oldJson.getString("matchId").equals(incoming.getString("matchId"))) {
                return false;
            }
            if (oldJson.getLong("startTime") != incoming.getLong("startTime")) {
                return false;
            }
            if (!oldJson.getString("randomToken").equals(incoming.getString("randomToken"))) {
                return false;
            }
            boolean oldHasPk = oldJson.has("matchHostPK");
            boolean newHasPk = incoming.has("matchHostPK");
            if (oldHasPk != newHasPk) {
                return false;
            }
            if (oldHasPk && !oldJson.getString("matchHostPK").equals(incoming.getString("matchHostPK"))) {
                return false;
            }
            return true;
        } catch (JSONException e) {
            return false;
        }
    }
}
