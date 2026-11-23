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

## Publish a qualified candidate

Run the [Private release candidate workflow](../.github/workflows/release-candidate.yml)
from `main` with the full commit SHA covered by the local acceptance evidence.
The workflow checks the successful CI and real-model runs for that commit and
audits the built images. Enable `publish` to push the four scanned Linux amd64 images to
private GHCR packages. The workflow verifies their digests and saves
`release.json` in the artifact named for that commit. Keep a copy with the
qualified release evidence for deploy and rollback.

The GHCR packages are linked to this private repository when first published.
If an existing package belongs to another repository, grant this repository's
workflow access through the package's GitHub settings. The VPS pulls with its
own scoped registry credential.

## Preflight, apply and verify

Use the approved Hetzner SSH user and host. Record the verified host key in
`known_hosts` before connecting. Confirm that SSH authentication succeeds and
the project's account can use Docker and Compose on that host.

```sh
ssh -o BatchMode=yes -o StrictHostKeyChecking=yes "$DEPLOY_HOST" 'docker info --format "{{.OSType}}" && docker compose version'
```

Add a Cloudflare Access Service Auth policy for a dedicated service token.
Place its `client_id` and `client_secret` in an owner-only JSON file on the
VPS. Use an Access policy and token restricted to this application. The
deployment command reads the file directly and prints only verification
results. The same credential verifies rollback.

Run these commands from the project checkout on the VPS. `DEPLOY_ARGS`
contains file paths and the Cloudflare team and audience identifiers.

```sh
make deploy-check DEPLOY_ARGS='--manifest release.json --cloudflare-team TEAM --cloudflare-audience AUD --cloudflare-credentials /secure/legacy-tunnel.json'
make deploy DEPLOY_ARGS='--manifest release.json --cloudflare-team TEAM --cloudflare-audience AUD --cloudflare-credentials /secure/legacy-tunnel.json --access-service-token /secure/legacy-access.json'
make rollback DEPLOY_ARGS='--cloudflare-team TEAM --cloudflare-audience AUD --cloudflare-credentials /secure/legacy-tunnel.json --access-service-token /secure/legacy-access.json'
```

The wrapper pulls pinned images with the VPS registry credential, validates
the tunnel configuration, waits for dependencies, checks the active
generation, and compares the running image IDs to the manifest digests.
It verifies that the public HTTPS endpoint denies anonymous access and that
the scoped Access token reaches the application's readiness endpoint. Those
checks run for deploy and rollback before the active manifest is recorded.
Verify user login, search, assistant and index propagation with an approved
application identity after rollout. Validate the model route with that same
synthetic account.

Rollback selects the previously verified manifest with the checkout's migration
fingerprint. If a deploy or rollback fails and the previously active manifest
has the same fingerprint, the wrapper reapplies it and repeats the checks.
The command still reports the failed operation. For schema changes use a
compatible backup and verify its restore in an isolated recovery stack before
routing traffic.

The local preflight used synthetic inputs against 37 rendered services and
the pinned Cloudflare connector's ingress validator. Live Tunnel/Access
identity, model, package registry pulls and remote deployment depend on
destination credentials and a qualified candidate.
