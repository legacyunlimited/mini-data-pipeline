from pathlib import Path
import time

src = Path("netflix_titles.csv").read_text().splitlines()
header, rows = src[0], src[1:]

Path("staging").mkdir(exist_ok=True)
staging = Path("staging/flink_out.csv")
staging.write_text(header + "\n")  # reset with header

# pretend stream: append a few rows at a time
batch_size = 2
for i in range(0, len(rows), batch_size):
    chunk = rows[i:i+batch_size]
    with staging.open("a") as f:
        for line in chunk:
            f.write(line + "\n")
    # tiny pause just to simulate “streaming”
    time.sleep(0.2)

print("Staged micro-batches to staging/flink_out.csv")

