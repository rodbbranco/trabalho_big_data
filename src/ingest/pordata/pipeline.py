from pathlib import Path
import subprocess
import sys
import time

# Configuration
BASE_DIR = Path(__file__).resolve().parent

STEPS = ["download.py", "convert.py", "batch.py", "transform.py"]


def run_pipeline():
    start_time = time.perf_counter()

    print("Starting PORDATA pipeline...")

    for step in STEPS:

        print(f"\nRunning: {step}")

        try:
            subprocess.run(
                [sys.executable, str(BASE_DIR / step)],
                cwd=BASE_DIR,
                check=True
            )

            print(f"Completed: {step}")

        except subprocess.CalledProcessError:
            print(f"Pipeline failed at: {step}")
            sys.exit(1)

    elapsed_time = time.perf_counter() - start_time

    print("\nPipeline completed successfully.")
    print(f"Total execution time: {elapsed_time:.2f} seconds")

if __name__ == "__main__":
    run_pipeline()