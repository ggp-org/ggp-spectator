package org.ggp.spectator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes match update events to Google Cloud Pub/Sub via REST using ADC
 * without pulling the heavy gRPC Pub/Sub client onto an F1 App Engine instance.
 */
public final class PubSubRestPublisher implements MatchPublisherHook {
    private static final Logger LOG = LoggerFactory.getLogger(PubSubRestPublisher.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PUBSUB_SCOPE = "https://www.googleapis.com/auth/pubsub";
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(2);

    private final URI publishEndpoint;
    private final HttpClient httpClient;
    private final GoogleCredentials credentials;

    public PubSubRestPublisher(String topicName, GoogleCredentials credentials) {
        this.publishEndpoint = URI.create("https://pubsub.googleapis.com/v1/" + topicName + ":publish");
        this.httpClient = HttpClient.newBuilder()
            .connectTimeout(REQUEST_TIMEOUT)
            .build();
        this.credentials = credentials;
    }

    public static MatchPublisherHook createOrNoop(String topicName) {
        if (topicName == null || topicName.isBlank()) {
            return MatchPublisherHook.noop();
        }
        try {
            GoogleCredentials creds = GoogleCredentials.getApplicationDefault()
                .createScoped(Collections.singletonList(PUBSUB_SCOPE));
            return new PubSubRestPublisher(topicName.trim(), creds);
        } catch (Exception e) {
            LOG.warn("Failed to initialize Pub/Sub ADC credentials; events will not be published: {}", e.getMessage());
            return MatchPublisherHook.noop();
        }
    }

    @Override
    public void publishMatchEvent(String matchUrl, String matchKey, boolean isCompleted) {
        try {
            credentials.refreshIfExpired();
            AccessToken token = credentials.getAccessToken();
            if (token == null || token.getTokenValue() == null || token.getTokenValue().isBlank()) {
                LOG.warn("Skipping Pub/Sub publish for {}: empty access token", matchKey);
                return;
            }

            ObjectNode payload = MAPPER.createObjectNode();
            payload.put("matchURL", matchUrl);
            payload.put("matchKey", matchKey);
            payload.put("isCompleted", isCompleted);

            String encoded = Base64.getEncoder()
                .encodeToString(payload.toString().getBytes(StandardCharsets.UTF_8));

            ObjectNode body = MAPPER.createObjectNode();
            ArrayNode messages = body.putArray("messages");
            messages.addObject().put("data", encoded);

            HttpRequest request = HttpRequest.newBuilder(publishEndpoint)
                .timeout(REQUEST_TIMEOUT)
                .header("Authorization", "Bearer " + token.getTokenValue())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString(), StandardCharsets.UTF_8))
                .build();

            httpClient.sendAsync(request, HttpResponse.BodyHandlers.discarding())
                .whenComplete((resp, err) -> {
                    if (err != null) {
                        LOG.warn("Pub/Sub publish failed for {}: {}", matchKey, err.getMessage());
                    } else if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                        LOG.warn("Pub/Sub publish returned HTTP {} for {}", resp.statusCode(), matchKey);
                    }
                });
        } catch (Exception e) {
            LOG.warn("Unable to dispatch Pub/Sub event for {}: {}", matchKey, e.getMessage());
        }
    }
}
