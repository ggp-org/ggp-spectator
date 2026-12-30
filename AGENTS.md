# Agent & Contributor Rules (`ggp-spectator`)

Read `../ggp-appengine/COMPATIBILITY.md` before changing publish, read, or feed endpoints.

## Non-Negotiable Invariants
1. **`matches.ggp.org` and `matchbox.ggp.org` publish & read backwards compatibility**:
   - Keep `secure: optional` in `app.yaml` so older, unmodified `ggp-base` `MatchPublisher` clients can publish and read over both plain `http://` and `https://` (no HSTS).
   - Preserve `POST /` accepting `AUTH` and `DATA` (form body and query-string fallback) and returning HTTP `200` `text/plain` with `<matchKey>\n`.
   - Preserve deterministic SHA-1 match key derivation, forward-only match updates, `GET /matches/<key>/`, and Atom/JSON feeds.
   - Always accept and verify both legacy `A0` (`SHA1WithRSA`) and modern `A1` (`SHA256WithRSA`) match signatures, as well as unsigned matches without `matchHostPK`.
   - Keep per-IP write/read rate limits high enough that active match hosts and tournament runners never hit HTTP `429`.

Run `../ggp-appengine/tools/ggp check` before committing or deploying.
