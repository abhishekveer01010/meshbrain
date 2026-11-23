import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]

if str(root) not in sys.path:
    sys.path.insert(0, str(root))

from meshbrain_resilience import ResilienceStore

database = root / "data" / "state" / "meshbrain.db"

if not database.is_file():
    raise SystemExit(f"M1 database not found: {database}")

store = ResilienceStore(database)

for table in ("workflows", "stages", "attempts"):
    rows = store.dump_table(table)

    print(f"\n{'=' * 72}")
    print(f"TABLE: {table} | ROWS: {len(rows)}")

    for row in rows:
        print(json.dumps(row, indent=2, sort_keys=True, default=str))