"""Read a downloaded run directory, preserving the paths relative to the disk root."""
import hashlib
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq

root = Path(sys.argv[1]).resolve()
manifest = json.loads((root / sys.argv[2]).read_text(encoding="utf-8"))
rows = 0
for part in manifest["parts"]:
    path = (root / part["path"]).resolve()
    if not path.is_relative_to(root):
        raise ValueError("Part outside storage root")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != part["sha256"]:
        raise ValueError(f"Checksum mismatch for {path.name}")
    count = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=4096):
        # Process each record batch here.
        count += batch.num_rows
    if count != part["rows"]:
        raise ValueError(f"Row count mismatch for {path.name}")
    rows += count
if rows != manifest["rows"]:
    raise ValueError("Manifest total mismatch")
print(f"Read {rows} rows in {len(manifest['parts'])} parts")
