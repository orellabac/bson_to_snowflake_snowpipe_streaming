#!/usr/bin/env python3
"""Generate sample .bson files for testing the streaming pipeline."""

import os
import sys
from datetime import datetime, timedelta
from random import choice, randint, random
from bson import encode
from bson.objectid import ObjectId
from bson.decimal128 import Decimal128
from decimal import Decimal

TAGS = ["web", "mobile", "api", "batch", "iot", "edge"]

def make_document(i: int) -> bytes:
    doc = {
        "_id": ObjectId(),
        "name": f"event_{i}",
        "value": Decimal128(Decimal(str(round(random() * 1000, 4)))),
        "tags": [choice(TAGS) for _ in range(randint(1, 3))],
        "nested": {
            "counter": i,
            "flag": i % 2 == 0,
        },
        "created_at": datetime.utcnow() - timedelta(seconds=randint(0, 86400)),
    }
    return encode(doc)

def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else "sample_data"
    n_files = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    docs_per_file = int(sys.argv[3]) if len(sys.argv) > 3 else 500

    os.makedirs(out_dir, exist_ok=True)

    for f_idx in range(n_files):
        path = os.path.join(out_dir, f"sample_{f_idx:03d}.bson")
        with open(path, "wb") as fh:
            for d_idx in range(docs_per_file):
                fh.write(make_document(f_idx * docs_per_file + d_idx))
        print(f"  Created {path}  ({docs_per_file} docs)")

    print(f"Generated {n_files} files × {docs_per_file} docs = {n_files * docs_per_file} total")

if __name__ == "__main__":
    main()
