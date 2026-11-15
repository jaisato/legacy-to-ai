"""Pin and warm local generation. No source credentials or Docker socket."""
import json
import urllib.request

BASE = "http://generation:11434"
MODEL = "qwen2.5:7b"
DIGEST = "845dbda0ea48ed749caafd9e6037047aa19acfcfd82e704d7ca97d631a0b697e"


def request(path, data=None, timeout=15):
    req = urllib.request.Request(BASE + path,
        data=None if data is None else json.dumps(data).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.load(response)


def verify():
    models = [m for m in request("/api/tags")["models"] if m["name"] == MODEL]
    if not models:
        result = request("/api/pull", {"model": MODEL, "stream": False}, 1800)
        if result.get("status") != "success":
            raise RuntimeError("Generation download failed")
        models = [m for m in request("/api/tags")["models"] if m["name"] == MODEL]
    if len(models) != 1 or models[0]["digest"].removeprefix("sha256:") != DIGEST:
        raise RuntimeError("Generation manifest differs from reviewed pin")
    result = request("/api/chat", {"model": MODEL, "stream": False, "keep_alive": -1,
        "messages": [{"role": "user", "content": 'Return exactly this JSON: {"ready":true}'}],
        "format": "json", "options": {"temperature": 0, "num_predict": 32, "num_ctx": 4096}}, 180)
    if json.loads(result["message"]["content"]) != {"ready": True}:
        raise RuntimeError("Generation verification failed")
    print("Pinned Qwen2.5 7B manifest and real JSON generation verified.")


if __name__ == "__main__":
    verify()
