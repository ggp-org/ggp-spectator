package org.ggp.spectator;

import external.JSON.JSONArray;
import external.JSON.JSONException;
import external.JSON.JSONObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.ggp.cloud.web.XmlEscaper;

/**
 * Immutable representation of a Datastore {@code AtomKeyFeed} entity.
 */
public record FeedRecord(
    String feedKey,
    List<FeedEntry> entries,
    Instant lastUpdated,
    long count
) {
    public static final int MAX_ENTRIES = 100;

    public record FeedEntry(String matchKey, Instant timestamp, long index) {}

    public FeedRecord {
        entries = List.copyOf(entries);
    }

    public FeedRecord withAppended(String matchKey, Instant now) {
        long nextCount = count + 1L;
        List<FeedEntry> updated = new ArrayList<>(entries.size() + 1);
        updated.addAll(entries);
        updated.add(new FeedEntry(matchKey, now, nextCount));
        while (updated.size() > MAX_ENTRIES) {
            updated.remove(0);
        }
        return new FeedRecord(feedKey, updated, now, nextCount);
    }

    public String toAtomFeed(String canonicalBaseUrl) {
        String safeFeedKey = XmlEscaper.escape(feedKey);
        String baseUrl = XmlEscaper.escape(canonicalBaseUrl);
        String selfUrl = baseUrl + "/matches/feeds/" + safeFeedKey + ".atom";
        String atomId = "tag:matches.ggp.org,2010-01-01:/matches/feeds/" + safeFeedKey + ".atom";

        StringBuilder b = new StringBuilder();
        b.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        b.append("<feed xmlns=\"http://www.w3.org/2005/Atom\">\n");
        b.append("   <title>GGP Spectator Server Feed [").append(safeFeedKey).append("]</title>\n");
        b.append("   <link rel=\"self\" href=\"").append(selfUrl).append("\" type=\"application/atom+xml\"/>\n");
        b.append("   <updated>").append(MatchRecord.formatAtomDate(lastUpdated)).append("</updated>\n");
        b.append("   <author><name>GGP Spectator Server</name></author>\n");
        b.append("   <id>").append(atomId).append("</id>\n\n");

        for (int i = entries.size() - 1; i >= 0; i--) {
            FeedEntry entry = entries.get(i);
            String safeMatchKey = XmlEscaper.escape(entry.matchKey());
            String entryTime = MatchRecord.formatAtomDate(entry.timestamp());
            String entryId = atomId + "/" + entry.index();
            b.append("   <entry>\n");
            b.append("      <title>Match</title>\n");
            b.append("      <link href=\"").append(baseUrl).append("/matches/").append(safeMatchKey).append("/\"/>\n");
            b.append("      <id>").append(entryId).append("</id>\n");
            b.append("      <updated>").append(entryTime).append("</updated>\n");
            b.append("      <summary>Match event occurred.</summary>\n");
            b.append("   </entry>\n");
        }
        b.append("</feed>\n");
        return b.toString();
    }

    public String toJsonFeed() {
        try {
            JSONObject obj = new JSONObject();
            JSONArray array = new JSONArray();
            for (int i = entries.size() - 1; i >= 0; i--) {
                array.put(entries.get(i).matchKey());
            }
            obj.put(feedKey, array);
            return obj.toString();
        } catch (JSONException e) {
            return null;
        }
    }
}
