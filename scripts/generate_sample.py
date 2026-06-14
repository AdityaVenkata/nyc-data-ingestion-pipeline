"""Generate a small, realistic NYC 311 sample that mirrors the Socrata API payload.

Includes intentional edge cases so the pipeline's cleaning, dedupe, and MERGE logic
are actually exercised:
  - duplicate unique_keys (later record should win)
  - blank / lowercase borough values (should standardize)
  - a row with a null unique_key (should be dropped in silver)
  - open requests with null closed_date
"""
import json
import random
from datetime import datetime, timedelta

random.seed(42)

BOROUGHS = ["BROOKLYN", "QUEENS", "MANHATTAN", "BRONX", "STATEN ISLAND"]
COMPLAINTS = [
    ("DSNY", "Department of Sanitation", "Noise", "Loud Music/Party"),
    ("NYPD", "New York City Police Department", "Illegal Parking", "Blocked Hydrant"),
    ("HPD", "Dept of Housing Preservation and Development", "HEAT/HOT WATER", "No Heat"),
    ("DOT", "Department of Transportation", "Street Condition", "Pothole"),
    ("DEP", "Department of Environmental Protection", "Water System", "Hydrant Leaking"),
]

rows = []
base = datetime(2024, 11, 1, 8, 0, 0)
for i in range(28):
    agency, agency_name, complaint, descriptor = random.choice(COMPLAINTS)
    created = base + timedelta(hours=i * 5)
    closed = created + timedelta(hours=random.randint(2, 96)) if random.random() > 0.3 else None
    rows.append(
        {
            "unique_key": str(61000000 + i),
            "created_date": created.strftime("%Y-%m-%dT%H:%M:%S.000"),
            "closed_date": closed.strftime("%Y-%m-%dT%H:%M:%S.000") if closed else None,
            "agency": agency,
            "agency_name": agency_name,
            "complaint_type": complaint,
            "descriptor": descriptor,
            "borough": random.choice(BOROUGHS),
            "incident_zip": str(random.randint(10001, 11697)),
            "city": random.choice(["BROOKLYN", "NEW YORK", "Astoria", "bronx"]),
            "status": "Closed" if closed else "Open",
            "resolution_description": "Resolved." if closed else None,
            "latitude": round(random.uniform(40.5, 40.9), 6),
            "longitude": round(random.uniform(-74.2, -73.7), 6),
        }
    )

# Edge case 1: duplicate unique_key with a LATER created_date and updated status.
dupe = dict(rows[5])
dupe["created_date"] = (base + timedelta(hours=200)).strftime("%Y-%m-%dT%H:%M:%S.000")
dupe["status"] = "Closed"
dupe["closed_date"] = (base + timedelta(hours=205)).strftime("%Y-%m-%dT%H:%M:%S.000")
rows.append(dupe)

# Edge case 2: blank borough (should become UNSPECIFIED).
rows[10]["borough"] = ""

# Edge case 3: null unique_key (should be dropped in silver).
bad = dict(rows[0])
bad["unique_key"] = None
rows.append(bad)

with open("data/sample_311.json", "w") as fh:
    json.dump(rows, fh, indent=2)
print(f"Wrote {len(rows)} sample rows to data/sample_311.json")
