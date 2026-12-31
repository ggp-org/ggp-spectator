package org.ggp.spectator;

import external.JSON.JSONArray;
import external.JSON.JSONException;
import external.JSON.JSONObject;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import org.ggp.base.util.crypto.BaseHashing;
import org.ggp.cloud.security.MatchSignatures;
import org.ggp.base.util.symbol.factory.SymbolFactory;
import org.ggp.base.util.symbol.factory.exceptions.SymbolFormatException;
import org.ggp.base.util.symbol.grammar.SymbolList;

/**
 * Validation checks and legacy SHA-1 match-key derivation for GGP spectator matches.
 */
public final class MatchValidation {
    private static final long MIN_REASONABLE_TIME_MS = 1_200_000_000_000L;
    private static final long ONE_WEEK_MS = 604_800_000L;

    private static final Set<String> VALID_KEYS = new HashSet<>(Arrays.asList(
        "randomToken", "playerNamesFromHost", "weight", "analysisClock", "moves", "states",
        "scrambled", "gameName", "goalValues", "isPlayerHuman", "startTime", "playClock",
        "stateTimes", "gameRoleNames", "tournamentNameFromHost", "errors", "matchHostSignature",
        "startClock", "matchId", "gameMetaURL", "previewClock", "matchHostPK", "isAborted",
        "isCompleted", "gameRulesheetHash"
    ));

    private MatchValidation() {}

    public static class ValidationException extends IOException {
        public ValidationException(String message) {
            super(message);
        }
    }

    /**
     * Validates {@code gameMetaURL} allowing both legacy {@code http://} and modern {@code https://}
     * pointing to {@code games.ggp.org/{base,dresden,stanford}/.../v<N>}.
     */
    public static void validateGameMetaUrl(String rawUrl) throws ValidationException {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new ValidationException("Missing gameMetaURL.");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Malformed gameMetaURL.");
        }
        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            throw new ValidationException("Disallowed gameMetaURL scheme.");
        }
        if (uri.getRawUserInfo() != null) {
            throw new ValidationException("Userinfo is not permitted in gameMetaURL.");
        }
        String host = uri.getHost();
        if (host == null || !host.equalsIgnoreCase("games.ggp.org")) {
            throw new ValidationException("Repository not whitelisted: " + host);
        }
        String rawPath = uri.getRawPath();
        if (rawPath == null || rawPath.contains("..") || rawPath.contains("\\")) {
            throw new ValidationException("Invalid gameMetaURL path.");
        }
        URI normalized = uri.normalize();
        String path = normalized.getPath();
        if (path == null || path.contains("..")
            || (!path.startsWith("/base/") && !path.startsWith("/dresden/") && !path.startsWith("/stanford/"))) {
            throw new ValidationException("Repository path not whitelisted: " + path);
        }
        String trimmedPath = path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
        int versionSlash = trimmedPath.lastIndexOf("/v");
        if (versionSlash < 0 || versionSlash + 2 >= trimmedPath.length()) {
            throw new ValidationException("gameMetaURL is not properly version-qualified.");
        }
        String versionPart = trimmedPath.substring(versionSlash + 2);
        try {
            int version = Integer.parseInt(versionPart);
            if (version < 0) {
                throw new ValidationException("gameMetaURL version must be non-negative.");
            }
        } catch (NumberFormatException e) {
            throw new ValidationException("gameMetaURL is not properly version-qualified.");
        }
    }

    /**
     * Exact legacy SHA-1 match key derivation matching {@code ggp.spectator.MatchData#computeKeyAttempt}.
     */
    public static String computeMatchKey(JSONObject json, int attempt) {
        try {
            String key = BaseHashing.computeSHA1Hash(json.getString("matchId"));
            key += "." + json.getLong("startTime");
            key += "." + BaseHashing.computeSHA1Hash(json.getString("randomToken"));
            if (json.has("matchHostPK")) {
                key += "." + BaseHashing.computeSHA1Hash(json.getString("matchHostPK"));
            }
            key += "-" + attempt;
            return BaseHashing.computeSHA1Hash(key);
        } catch (JSONException e) {
            return "";
        }
    }

    public static void performCreationValidationChecks(JSONObject newMatchJSON) throws ValidationException {
        try {
            verifyReasonableTime(newMatchJSON.getLong("startTime"));

            if (newMatchJSON.getString("randomToken").length() < 12) {
                throw new ValidationException("Random token is too short.");
            }

            if (newMatchJSON.has("matchHostPK") && !newMatchJSON.has("matchHostSignature")) {
                throw new ValidationException("Signatures required for matches identified with public keys.");
            }
        } catch (JSONException e) {
            throw new ValidationException("Could not parse JSON: " + e);
        }
    }

    public static void performUpdateInvariantValidationChecks(JSONObject oldMatchJSON, JSONObject newMatchJSON)
        throws ValidationException {
        try {
            verifyEquals(oldMatchJSON, newMatchJSON, "matchId");
            verifyEquals(oldMatchJSON, newMatchJSON, "startTime");
            verifyEquals(oldMatchJSON, newMatchJSON, "randomToken");
            verifyEquals(oldMatchJSON, newMatchJSON, "matchHostPK");
            verifyEquals(oldMatchJSON, newMatchJSON, "startClock");
            verifyEquals(oldMatchJSON, newMatchJSON, "playClock");
            verifyEquals(oldMatchJSON, newMatchJSON, "gameMetaURL");
            verifyEquals(oldMatchJSON, newMatchJSON, "gameName");
            verifyEquals(oldMatchJSON, newMatchJSON, "gameRulesheetHash");
        } catch (JSONException e) {
            throw new ValidationException("Could not parse JSON: " + e);
        }
    }

    public static void performUpdateForwardValidationChecks(JSONObject oldMatchJSON, JSONObject newMatchJSON)
        throws ValidationException {
        try {
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "gameRoleNames", false, false, false);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "isPlayerHuman", false, false, false);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "playerNamesFromHost", false, false, true);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "moves", true, false, false);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "errors", true, false, false);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "states", true, true, false);
            verifyOptionalArraysEqual(oldMatchJSON, newMatchJSON, "stateTimes", true, false, false);
            if (oldMatchJSON.has("isCompleted") && newMatchJSON.has("isCompleted")
                && oldMatchJSON.getBoolean("isCompleted") && !newMatchJSON.getBoolean("isCompleted")) {
                throw new ValidationException("Cannot transition from completed to not-completed.");
            }
        } catch (JSONException e) {
            throw new ValidationException("Could not parse JSON: " + e);
        }
    }

    public static void performInternalConsistencyChecks(JSONObject matchJson) throws ValidationException {
        try {
            verifyNoNulls(matchJson, "theMatchJSON");
            verifyHas(matchJson, "matchId");
            verifyHas(matchJson, "startTime");
            verifyHas(matchJson, "randomToken");
            verifyHas(matchJson, "startClock");
            verifyHas(matchJson, "playClock");
            verifyHas(matchJson, "states");
            verifyHas(matchJson, "moves");
            verifyHas(matchJson, "stateTimes");
            verifyHas(matchJson, "gameMetaURL");

            Iterator<?> keyIterator = matchJson.keys();
            while (keyIterator.hasNext()) {
                String key = keyIterator.next().toString();
                if (!VALID_KEYS.contains(key) && !key.startsWith("x-")) {
                    throw new ValidationException("Unexpected key: " + key);
                }
            }

            validateGameMetaUrl(matchJson.getString("gameMetaURL"));

            int movesLength = matchJson.getJSONArray("moves").length();
            int statesLength = matchJson.getJSONArray("states").length();
            int stateTimesLength = matchJson.getJSONArray("stateTimes").length();
            if (statesLength < 1) {
                throw new ValidationException("The initial state must be present before a match is published.");
            }
            if (statesLength != stateTimesLength) {
                throw new ValidationException("There are " + statesLength + " states, but " + stateTimesLength + " state times.");
            }
            if (statesLength != movesLength + 1) {
                throw new ValidationException("There are " + statesLength + " states, but " + movesLength + " moves.");
            }
            if (movesLength > 0) {
                int nPlayers = matchJson.getJSONArray("moves").getJSONArray(0).length();
                for (int i = 0; i < movesLength; i++) {
                    JSONArray turnMoves = matchJson.getJSONArray("moves").getJSONArray(i);
                    if (nPlayers != turnMoves.length()) {
                        throw new ValidationException("Inconsistent player count in moves array at index " + i + ".");
                    }
                    verifyStringArray(turnMoves);
                }
                if (matchJson.has("goalValues")) {
                    if (matchJson.has("isCompleted") && !matchJson.getBoolean("isCompleted")) {
                        throw new ValidationException("goalValues is present when isCompleted is false.");
                    }
                    if (matchJson.getJSONArray("goalValues").length() != nPlayers) {
                        throw new ValidationException("goalValues length does not match player count.");
                    }
                }
                if (matchJson.has("playerNamesFromHost")) {
                    if (matchJson.getJSONArray("playerNamesFromHost").length() != nPlayers) {
                        throw new ValidationException("playerNamesFromHost length does not match player count.");
                    }
                }
            }
            if (matchJson.has("errors")) {
                JSONArray errors = matchJson.getJSONArray("errors");
                if (errors.length() != statesLength) {
                    throw new ValidationException("errors length does not match states length.");
                }
                int expectedPlayers = errors.getJSONArray(0).length();
                for (int i = 0; i < errors.length(); i++) {
                    JSONArray turnErrors = errors.getJSONArray(i);
                    if (turnErrors.length() != expectedPlayers) {
                        throw new ValidationException("Errors array lengths are inconsistent.");
                    }
                    verifyStringArray(turnErrors);
                }
                if (movesLength > 0) {
                    int nPlayers = matchJson.getJSONArray("moves").getJSONArray(0).length();
                    if (nPlayers != expectedPlayers) {
                        throw new ValidationException("Inconsistent player count between moves and errors arrays.");
                    }
                }
            }

            long lastTime = matchJson.getLong("startTime");
            verifyReasonableTime(lastTime);
            for (int i = 0; i < stateTimesLength; i++) {
                long stateTime = matchJson.getJSONArray("stateTimes").getLong(i);
                verifyReasonableTime(stateTime);
                if (lastTime > stateTime) {
                    throw new ValidationException("Time sequence goes backward.");
                }
                lastTime = stateTime;
            }

            if (matchJson.has("matchHostPK")) {
                if (!MatchSignatures.isSignedJson(matchJson)) {
                    throw new ValidationException("Match has a host-PK but is not signed.");
                }
                if (!MatchSignatures.verifySignedJson(matchJson)) {
                    throw new ValidationException("Match signature does not validate.");
                }
            } else if (matchJson.has("matchHostSignature")) {
                throw new ValidationException("Any match with a signature must also contain a matchHostPK field.");
            }
        } catch (JSONException e) {
            throw new ValidationException("Could not parse JSON: " + e);
        }
    }

    private static void verifyNoNulls(Object o, String objName) throws JSONException, ValidationException {
        if (o instanceof Boolean || o instanceof Number || o instanceof String) {
            return;
        }
        if (o == JSONObject.NULL) {
            throw new ValidationException("Found an unexpected null value in field " + objName);
        }
        if (o instanceof JSONObject obj) {
            String[] names = JSONObject.getNames(obj);
            if (names == null) {
                return;
            }
            for (String key : names) {
                if (key.equals("NULL")) {
                    continue;
                }
                if (obj.isNull(key)) {
                    throw new ValidationException("Found null value for field " + key + " in object " + objName);
                }
                verifyNoNulls(obj.get(key), key);
            }
        } else if (o instanceof JSONArray arr) {
            for (int i = 0; i < arr.length(); i++) {
                if (arr.isNull(i)) {
                    throw new ValidationException("Found null value for element " + i + " in array " + objName);
                }
                verifyNoNulls(arr.get(i), objName);
            }
        }
    }

    private static void verifyReasonableTime(long timeMs) throws ValidationException {
        if (timeMs < 0) {
            throw new ValidationException("Time is negative.");
        }
        if (timeMs < MIN_REASONABLE_TIME_MS) {
            throw new ValidationException("Time is before GGP Galaxy began.");
        }
        if (timeMs > System.currentTimeMillis() + ONE_WEEK_MS) {
            throw new ValidationException("Time is after a week from now.");
        }
    }

    private static void verifyStringArray(JSONArray arr) throws ValidationException {
        for (int i = 0; i < arr.length(); i++) {
            if (arr.optJSONArray(i) != null || arr.optJSONObject(i) != null || arr.isNull(i)) {
                throw new ValidationException("Expected string element in array at index " + i + ".");
            }
        }
    }

    private static void verifyHas(JSONObject obj, String key) throws ValidationException {
        if (!obj.has(key)) {
            throw new ValidationException("Could not find required field " + key);
        }
    }

    private static void verifyEquals(JSONObject oldObj, JSONObject newObj, String key)
        throws JSONException, ValidationException {
        if (!oldObj.has(key) && !newObj.has(key)) {
            return;
        }
        if (!oldObj.has(key)) {
            throw new ValidationException("Incompatibility for " + key + ": old is missing, new has value.");
        }
        if (!newObj.has(key) || !oldObj.get(key).equals(newObj.get(key))) {
            throw new ValidationException("Incompatibility for " + key + ".");
        }
    }

    private static void verifyOptionalArraysEqual(
        JSONObject oldObj,
        JSONObject newObj,
        String arrKey,
        boolean arrayCanExpand,
        boolean compareElementsAsSymbolSets,
        boolean allowEmptyToNonempty
    ) throws JSONException, ValidationException {
        if (!oldObj.has(arrKey) && !newObj.has(arrKey)) {
            return;
        }
        if (oldObj.has(arrKey) && !newObj.has(arrKey)) {
            throw new ValidationException("Array " + arrKey + " missing from new, present in old.");
        }
        if (!oldObj.has(arrKey)) {
            return;
        }
        JSONArray oldArr = oldObj.getJSONArray(arrKey);
        JSONArray newArr = newObj.getJSONArray(arrKey);
        if (!arrayCanExpand && oldArr.length() != newArr.length()) {
            throw new ValidationException("Array " + arrKey + " length changed.");
        }
        if (newArr.length() < oldArr.length()) {
            throw new ValidationException("Array " + arrKey + " shrank.");
        }
        for (int i = 0; i < oldArr.length(); i++) {
            if (compareElementsAsSymbolSets) {
                Set<String> oldSet = generateSymbolSet(oldArr.get(i).toString());
                Set<String> newSet = generateSymbolSet(newArr.get(i).toString());
                if (oldSet == null || newSet == null || !oldSet.equals(newSet)) {
                    throw new ValidationException("Array " + arrKey + " symbol-set mismatch at element " + i + ".");
                }
            } else if (oldArr.get(i) instanceof JSONArray) {
                if (!(newArr.get(i) instanceof JSONArray)) {
                    throw new ValidationException("Array " + arrKey + " element type changed at index " + i + ".");
                }
                if (!oldArr.getJSONArray(i).toString().equals(newArr.getJSONArray(i).toString())) {
                    throw new ValidationException("Array " + arrKey + " mismatch at element " + i + ".");
                }
            } else if (!oldArr.get(i).equals(newArr.get(i))) {
                boolean allowedFill = allowEmptyToNonempty
                    && oldArr.get(i).toString().isEmpty()
                    && !newArr.get(i).toString().isEmpty();
                if (!allowedFill) {
                    throw new ValidationException("Array " + arrKey + " mismatch at element " + i + ".");
                }
            }
        }
    }

    private static Set<String> generateSymbolSet(String raw) {
        try {
            Set<String> result = new HashSet<>();
            SymbolList list = (SymbolList) SymbolFactory.create(raw);
            for (int i = 0; i < list.size(); i++) {
                result.add(list.get(i).toString());
            }
            return result;
        } catch (SymbolFormatException | ClassCastException e) {
            return null;
        }
    }
}
