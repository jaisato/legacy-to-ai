"""Install the reviewed embedding model and reject changed registry tags.

Ollama API: https://docs.ollama.com/api/pull and /api/tags.
This container has no Docker socket, secrets or model-volume access.
"""
import json
import urllib.request

BASE = "http://ollama:11434"
MODEL = "bge-m3:567m"
DIGEST = "7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab"


def request(path, data=None, timeout=15):
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(BASE + path, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def model_digest():
    matches = [m for m in request("/api/tags")["models"] if m["name"] == MODEL]
    return matches[0]["digest"].removeprefix("sha256:") if matches else None


current = model_digest()
if current is None:
    result = request("/api/pull", {"model": MODEL, "stream": False}, timeout=1800)
    if result.get("status") != "success":
        raise SystemExit("Embedding model download failed")
    current = model_digest()
if current != DIGEST:
    raise SystemExit("Embedding model digest differs from the reviewed pin; refusing to serve it")
result = request("/api/embed", {"model": MODEL, "input": "Verificación del modelo local", "keep_alive": -1, "truncate": False, "options": {"num_ctx": 8192}}, timeout=180)
if len(result.get("embeddings", [[]])[0]) != 1024:
    raise SystemExit("Embedding model dimension mismatch")
print("Pinned BGE-M3 manifest and 1024-dimensional real embedding verified.")
