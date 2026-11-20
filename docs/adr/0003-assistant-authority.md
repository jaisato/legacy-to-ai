# Commerce authorization applies to every assistant tool

Use the authenticated caller's identity for assistant reads. Share the four
read-tool capabilities with MCP, validate model-selected arguments and check
object access in the source services. Prices, stock, order state and entity
versions come from current source results. Rendering uses deterministic
Spanish templates with references and an explicit abstention status.

Inference is isolated from credentials and from source content that could
contain untrusted instructions. The model handles ambiguous requests and
catalog discovery. Explicit single-entity reads can be resolved in the
application, and direct mutation commands abstain.

Track multilingual quality on a frozen split and record a separate
regression rerun after observing acceptance failures. Do not substitute
synthetic CI model output for evidence from local generation.
