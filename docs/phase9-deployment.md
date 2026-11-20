# Private deployment on Hetzner

The production Compose stack uses the base, search, analytics and production
files. It has no host port bindings or local image builds. The Cloudflare named
tunnel is the ingress for `legacy-ai.jasato.com` and validates the Access
application audience before proxying to the origin. Application identities and
order/catalog authorization still apply. The single-node Kafka deployment has
a single point of failure.

## Prepare the host

Clone the repository into a dedicated directory on the VPS. Use an existing
Hetzner instance with Docker Engine and Compose that supports `!reset`. Use a
scoped GHCR read credential to log in to `ghcr.io` on that host. Keep SSH open
only to the approved operator network and allow the tunnel's outbound
connections. The provisional size is 8 vCPU, 32 GB RAM and 160 GB disk.
Size the deployment against the acceptance run and disk retention.

Provision an Access application on the exact hostname and a locally managed
named tunnel. Restrict the Access allow policy to the intended users. Route the
hostname to the tunnel and keep only its particular credential JSON on the host.
The production script configures the Access audience and a default 404 rule.
See [Cloudflare ingress and Access parameters](https://developers.cloudflare.com/tunnel/reference/origin-parameters/).

Prepare the owner-only `.env.production` file with the same application,
database and analytics keys as the local bootstrap plus the HTTPS
`ASSISTANT_MODEL_BASE_URL`, `ASSISTANT_MODEL` and
`ASSISTANT_MODEL_API_KEY`. Prepare the analytics bindings with
`python3 scripts/analytics-secrets.py --env-file .env.production` using the
same underlying secrets. Do not rotate
persistent database, S3 or catalog credentials implicitly during an update.
The tunnel credential and its state directory must be readable by the Compose
`LOCAL_UID:LOCAL_GID` user with no group/world access on the host.

A release manifest has `commit`, `migration_sha256` and an `images` object
with `app`, `search`, `analytics-ingest` and `analytics-publisher`. Each
image is `ghcr.io/jaisato/legacy-to-ai-<component>@sha256:<digest>` from
a private package. Obtain the schema fingerprint with
`python3 scripts/release-deploy.py fingerprint` on its commit. Release
publication depends on the agreed real-model, quality and security evidence.

## Preflight, apply and verify

Run the following on the destination host with its approved release manifest
and tunnel values. `DEPLOY_ARGS` is a Make argument containing the paths and
the public Cloudflare identifiers, never the secret itself.

```sh
make deploy-check DEPLOY_ARGS='--manifest release.json --cloudflare-team TEAM --cloudflare-audience AUD --cloudflare-credentials /secure/legacy-tunnel.json'
make deploy DEPLOY_ARGS='--manifest release.json --cloudflare-team TEAM --cloudflare-audience AUD --cloudflare-credentials /secure/legacy-tunnel.json'
```

The wrapper pulls the pinned images, waits for core health, registers Connect,
starts the analytics/search profiles and checks the active generation before
starting the tunnel. It records the active manifest only after those checks.
Ensure the outside hostname returns Access authentication to unauthenticated
clients, verify rejection of a mismatched Access audience, then use an approved
identity to check application login, search, assistant and index propagation.
Check the production model route and the live health after a restart.

`make rollback` takes the same tunnel/env arguments and chooses the prior
manifest. It requires that the prior release and current checkout share the
migration fingerprint. A schema-changing rollback requires restoration of a
compatible backup into an isolated recovery stack and verification before
routing traffic. If a rollout stops midway, retain its Compose output and
check current running images before deciding whether to reapply or restore.

The local preflight used synthetic inputs against 37 rendered services and
the pinned Cloudflare connector's ingress validator. Live Tunnel/Access
identity, model, package registry pulls and remote deployment depend on
destination credentials and a qualified candidate.
