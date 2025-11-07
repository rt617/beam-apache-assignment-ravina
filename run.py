import os, sys, urllib.request, gzip, glob, json
import pytest

DATA_DIR = "data"
CSV_PATH = os.path.join(DATA_DIR, "transactions.csv")
CSV_URL = "https://storage.googleapis.com/cloud-samples-data/bigquery/sample-transactions/transactions.csv"

def ensure_data():
    os.makedirs(DATA_DIR, exist_ok=True)
    if not os.path.exists(CSV_PATH):
        print(f"Downloading CSV to {CSV_PATH} ...")
        urllib.request.urlretrieve(CSV_URL, CSV_PATH)
        print("Download complete.")

def run_tests():
    print("Running unit tests...")
    rc = pytest.main(["-q"])
    if rc != 0:
        print("Tests failed."); sys.exit(rc)
    print("All tests passed.")

def run_pipeline():
    print("Running Task 2 pipeline...")
    from beam_jobs.task2 import run as run_task2
    run_task2()
    files = sorted(glob.glob(os.path.join("output", "results-*.jsonl.gz")))
    if not files:
        print("No output found in ./output"); sys.exit(1)
    print(f"Wrote: {files[0]}")
    print("Sample output (first 10 lines):")
    with gzip.open(files[0], "rt") as f:
        for i, line in enumerate(f):
            print(line.strip())
            if i == 9: break

if __name__ == "__main__":
    ensure_data()
    run_tests()
    run_pipeline()

