# ggp-spectator

Signed match transcript ingestion, storage, and Atom feed service powering `matches.ggp.org` and `matchbox.ggp.org`.

## Architecture

- **Runtime:** Java 21 + Javalin 6.3.0 (`org.ggp.spectator.SpectatorServer`) on App Engine Standard Gen 2 (`app.yaml`, `java21`)
- **Shared library:** `org.ggp:ggp-cloud-common:2.0.0` (from `ggp-org/ggp-appengine`)
- **Functions:** Validates match payloads and SHA-1 match keys, serves `/matches/{key}/` transcripts and Atom feeds, and notifies downstream ingestion via Pub/Sub (`GGP_PUBSUB_TOPIC`)

## Local Development & Deployment

With sibling repositories (`ggp-appengine`, `ggp-base`) checked out alongside:

```bash
# Run tests
../ggp-appengine/tools/ggp test spectator

# Build staged runtime JARs
../ggp-appengine/tools/ggp build spectator

# Deploy
../ggp-appengine/tools/ggp deploy spectator
```

Legacy pre-modernization code is preserved at tag `legacy-gae-java7`.
