"""Install official DuckDB extensions at image build and verify the reviewed binaries."""
import hashlib
import json
from pathlib import Path
import duckdb

lock = json.loads(Path('duckdb-extensions.json').read_text())
client = duckdb.connect()
if client.execute('SELECT version()').fetchone()[0] != lock['version'] or client.execute('PRAGMA platform').fetchone()[0] != lock['platform']:
    raise SystemExit('Unsupported DuckDB version/platform for pinned extensions')
client.execute("SET extension_directory='/opt/duckdb-extensions'")
for entry in lock['extensions']:
    if entry['name'] not in ('httpfs', 'avro', 'iceberg'):
        raise SystemExit('Unexpected extension')
    client.execute('INSTALL ' + entry['name'] + " FROM 'https://extensions.duckdb.org'")
    path = Path('/opt/duckdb-extensions') / lock['version'] / lock['platform'] / (entry['name'] + '.duckdb_extension')
    if hashlib.sha256(path.read_bytes()).hexdigest() != entry['sha256']:
        raise SystemExit('DuckDB extension checksum changed')
client.close()
