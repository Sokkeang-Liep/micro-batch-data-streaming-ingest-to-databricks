import os
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "raw" / "sales_day_01.csv"
INPUT_DIR = ROOT / "data" / "stream_input"
TEMP_DIR = ROOT / "data" / "stream_temp"

INPUT_DIR.mkdir(parents=True, exist_ok=True)
TEMP_DIR.mkdir(parents=True, exist_ok=True)

with open(SOURCE, encoding="utf-8-sig") as f:
    header = f.readline()
    rows = f.readlines()

run_id = int(time.time())
for i in range(40):
    name = f"batch_{run_id}_{i:03d}.csv"
    temp_file = TEMP_DIR / name
    with open(temp_file, "w", encoding="utf-8") as f:
        f.write(header)
        f.writelines(rows[i * 100:(i + 1) * 100])
    # Move the finished file in one step so Spark never reads half a file
    os.replace(temp_file, INPUT_DIR / name)
    print(f"Sent {name} (100 sales)")
    time.sleep(3)