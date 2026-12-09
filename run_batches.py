import subprocess
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).parent

PROCESS_SCRIPT = SCRIPT_DIR / "process_batches.py"
COUNTER_FILE = SCRIPT_DIR / "next_batch.txt"

BIGDATA_PYTHON = Path.home() / "bigdata-env/bin/python"

if not COUNTER_FILE.exists():
    raise FileNotFoundError("next_batch.txt is missing. Stopping pipeline.")

if not BIGDATA_PYTHON.exists():
    raise FileNotFoundError(f"Python environment not found: {BIGDATA_PYTHON}")

batch_number = int(COUNTER_FILE.read_text().strip())

batch_id = f"batch_{batch_number:03d}"

print(f"\nStarting batch: {batch_id}", flush=True)

start_time = time.time()

result = subprocess.run(
    [str(BIGDATA_PYTHON), str(PROCESS_SCRIPT), batch_id]
)

end_time = time.time()

print(f"Execution time: {end_time - start_time:.2f} seconds")

if result.returncode == 0:
    COUNTER_FILE.write_text(str(batch_number + 1))
    print(f"{batch_id} completed successfully.")
    print(f"Next batch: batch_{batch_number + 1:03d}")
else:
    print(f"{batch_id} failed. Counter was not updated.")
    raise RuntimeError(f"Batch processing failed: {batch_id}")
