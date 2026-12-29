package org.ggp.spectator;

import external.JSON.JSONArray;
import external.JSON.JSONException;
import external.JSON.JSONObject;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Immutable representation of a Datastore {@code MatchData} entity.
 */
public record MatchRecord(
    String matchKey,
    String authToken,
    String matchJson,
    Instant lastUpdated
) {
    private static final DateTimeFormatter ATOM_DATE_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    public JSONObject parseMatchJson() throws JSONException {
        return new JSONObject(matchJson);
    }

    public boolean isCompleted() {
        try {
            JSONObject obj = parseMatchJson();
            return obj.has("isCompleted") && obj.getBoolean("isCompleted");
        } catch (JSONException e) {
            return false;
        }
    }

    /**
     * Formats this match's state transition history as an Atom 1.0 feed
     * matching legacy {@code ggp.spectator.MatchData#getAtomFeed()}.
     */
    public String toAtomFeed(String canonicalBaseUrl) {
        try {
            JSONObject json = parseMatchJson();
            JSONArray states = json.getJSONArray("states");
            JSONArray stateTimes = json.getJSONArray("stateTimes");
            int entryCount = Math.min(states.length(), stateTimes.length());
            if (entryCount == 0) {
                return null;
            }

            String safeKey = escapeXml(matchKey);
            String baseUrl = escapeXml(canonicalBaseUrl);
            String matchUrl = baseUrl + "/matches/" + safeKey + "/";
            String selfUrl = matchUrl + "feed.atom";
            String atomId = "tag:matches.ggp.org,2010-01-01:/matches/" + safeKey + "/";
            String updatedStr = formatAtomDate(Instant.ofEpochMilli(stateTimes.getLong(entryCount - 1)));

            StringBuilder b = new StringBuilder();
            b.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
            b.append("<feed xmlns=\"http://www.w3.org/2005/Atom\">\n");
            b.append("   <title>GGP Match [").append(safeKey).append("]</title>\n");
            b.append("   <link href=\"").append(matchUrl).append("\"/>\n");
            b.append("   <link rel=\"self\" href=\"").append(selfUrl).append("\" type=\"application/atom+xml\"/>\n");
            b.append("   <updated>").append(updatedStr).append("</updated>\n");
            b.append("   <author><name>GGP Spectator Server</name></author>\n");
            b.append("   <id>").append(atomId).append("</id>\n\n");

            for (int i = entryCount - 1; i >= 0; i--) {
                String stateTime = formatAtomDate(Instant.ofEpochMilli(stateTimes.getLong(i)));
                String stateId = "tag:matches.ggp.org,2010-01-01:/matches/" + safeKey + "/" + i;
                b.append("   <entry>\n");
                b.append("      <title>State Transition at ").append(stateTime).append("</title>\n");
                b.append("      <link href=\"").append(matchUrl).append("\"/>\n");
                b.append("      <id>").append(stateId).append("</id>\n");
                b.append("      <updated>").append(stateTime).append("</updated>\n");
                b.append("      <summary>State changed in underlying match.</summary>\n");
                b.append("   </entry>\n");
            }
            b.append("</feed>\n");
            return b.toString();
        } catch (JSONException e) {
            return null;
        }
    }

    public static String formatAtomDate(Instant instant) {
        return ATOM_DATE_FORMATTER.format(instant == null ? Instant.EPOCH : instant);
    }

    public static String escapeXml(String raw) {
        if (raw == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '&' -> out.append("&amp;");
                case '<' -> out.append("&lt;");
                case '>' -> out.append("&gt;");
                case '"' -> out.append("&quot;");
                case '\'' -> out.append("&apos;");
                default -> out.append(c);
            }
        }
        return out.toString();
    }
}
