"""Generate the deterministic old-warehouse CSV sample (amounts in cents)."""
from __future__ import annotations

import csv
import random
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "old_warehouse.csv"

# (biz_date, store, store-day status, serials to emit)
DAYS = [
    ("2026-11-30", "S001", "closed", [n for n in range(1, 41) if n not in (7, 8, 23)]),
    ("2026-11-30", "S002", "closed", list(range(1, 26))),
    ("2026-11-30", "S003", "closed", list(range(1, 11))),
    ("2026-11-30", "S004", "open", list(range(1, 6))),
    ("2026-12-01", "S001", "closed", list(range(1, 31))),
    ("2026-12-01", "S002", "closed", list(range(1, 13))),
]


def main() -> None:
    rng = random.Random(20261202)
    rows = []
    for biz_date, store, status, serials in DAYS:
        for seq in serials:
            amount = rng.randrange(1, 5_000_000)  # 0.01 .. 50,000.00 元
            rows.append((biz_date, store, status, seq, amount))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["biz_date", "store_code", "store_status", "seq_no", "amount_cents"])
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {OUT}")


if __name__ == "__main__":
    main()
