import logging
import time
from ingestion import ingest
from transform import transform
from load import load

# Logging setup 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

def run_pipeline():
    logger.info("=" * 60)
    logger.info("   CHICAGO FOOD INSPECTION PIPELINE STARTING")
    logger.info("=" * 60)

    start_time = time.time()

    # Step 1: Ingestion 
    logger.info("STEP 1/3 — INGESTION")
    logger.info("-" * 40)
    ingest()
    logger.info("STEP 1 COMPLETE ✓")

    # Step 2: Transform 
    logger.info("STEP 2/3 — TRANSFORMATION")
    logger.info("-" * 40)
    transform()
    logger.info("STEP 2 COMPLETE ✓")

    # Step 3: Load 
    logger.info("STEP 3/3 — LOAD")
    logger.info("-" * 40)
    load()
    logger.info("STEP 3 COMPLETE ✓")

    # Pipeline complete 
    end_time = time.time()
    duration = round(end_time - start_time, 2)

    logger.info("=" * 60)
    logger.info(f"   PIPELINE COMPLETE! Total time: {duration} seconds")
    logger.info("=" * 60)

if __name__ == "__main__":
    run_pipeline()