"""Single entry point for spark-submit / EMR Serverless: `run_pipeline.py run|maintain|bootstrap [--available-now]`."""
from lakehouse.jobs.pipeline import main

if __name__ == "__main__":
    main()
