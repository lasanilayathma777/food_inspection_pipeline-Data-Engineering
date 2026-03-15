import os
import shutil
import logging
from config import RAW_FILE, RAW_DIR

# Logging setup 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

def ingest():
    logger.info("Starting ingestion...")

    # Check if raw file exists
    if not os.path.exists(RAW_FILE):
        logger.error(f"Raw file not found: {RAW_FILE}")
        raise FileNotFoundError(f"Raw file not found: {RAW_FILE}")

    # Get file size 
    size_mb = os.path.getsize(RAW_FILE) / (1024 * 1024)
    logger.info(f"Found raw file: {RAW_FILE}")
    logger.info(f"File size: {size_mb:.2f} MB")

    # Validate it is a CSV 
    if not RAW_FILE.endswith(".csv"):
        logger.error("File is not a CSV!")
        raise ValueError("File must be a CSV file")

    # Count rows
    with open(RAW_FILE, "r", encoding="utf-8", errors="ignore") as f:
        row_count = sum(1 for _ in f) - 1  # minus header
    logger.info(f"Total rows in dataset: {row_count}")

    # Confirm data lake is ready 
    if not os.path.exists(RAW_DIR):
        os.makedirs(RAW_DIR)
        logger.info(f"Created raw directory: {RAW_DIR}")
    else:
        logger.info(f"Data lake ready at: {RAW_DIR}")

    logger.info("Ingestion complete! Raw data staged in data lake.")
    return True

if __name__ == "__main__":
    ingest()