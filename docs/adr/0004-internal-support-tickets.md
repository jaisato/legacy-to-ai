# Support tickets are an internal service API

Tickets are opened by another system's agent after a person approves its
proposal, not by commerce users. They use `/internal/v1/support-tickets` with a
dedicated service credential, outside the `/api` identity model and the
assistant tools, so neither a browser session, a user token nor the index
credential can open them. The caller names the tenant.

`external_ref` is the caller's deduplication key for one proposal. A repeated
identical request returns the original ticket, even under a new
`Idempotency-Key`, because a caller that crashed cannot know whether its request
committed. A different body for the same reference is a conflict, never an
update. `Idempotency-Key` keeps its usual meaning for retries of one request.

The approval token is a bearer credential: stored, it could be replayed by
anyone who reads the database or a backup. The caller sends only its SHA-256,
which still matches the caller's approval record, and the approver subject; the
token never reaches this service. Free text and approval fields stay out of the
outbox event.
