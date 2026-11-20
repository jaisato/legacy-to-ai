"""Validate the archive layout during extraction into fresh named volumes."""
import json
from pathlib import Path, PurePosixPath
import sys
import tarfile

expected = {"postgres-data", "kafka-data", "qdrant-data", "lake-data", "dagster-data"}
with tarfile.open(fileobj=sys.stdin.buffer, mode="r|gz") as archive:
    manifest = archive.next()
    if manifest is None or manifest.name != "manifest.json" or not manifest.isfile() or manifest.size > 16384:
        raise ValueError("Invalid backup manifest")
    data = json.load(archive.extractfile(manifest))
    if data["format"] != 1 or set(data["volumes"]) != expected:
        raise ValueError("Unexpected backup volume layout")
    seen = set()
    for item in archive:
        if item.name == "manifest.json":
            continue
        path = PurePosixPath(item.name)
        if path.is_absolute() or ".." in path.parts or not path.parts or path.parts[0] not in expected:
            raise ValueError("Unexpected path in backup")
        seen.add(path.parts[0])
        safe = tarfile.data_filter(item, "/restore")
        if safe is None:
            raise ValueError("Unsupported archive member")
        archive.extract(safe.replace(uid=item.uid, gid=item.gid, uname=None, gname=None),
                        path="/restore", numeric_owner=True, filter="fully_trusted")
    if seen != expected:
        raise ValueError("A required volume is missing")
print(json.dumps({"source_project": data["project"],
                  "tools_commit": data.get("tools_commit", data.get("commit")),
                  "service_images": data.get("service_images", {}), "volumes": sorted(seen)}))
