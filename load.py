import sqlite3
import pandas as pd
import logging
import os
from config import (
    ESTABLISHMENTS_FILE, INSPECTIONS_FILE,
    VIOLATIONS_FILE, FEATURES_FILE, DB_PATH
)

# Logging setup 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

def load():
    logger.info("Starting load phase...")

    # Connect to SQLite database 
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    logger.info(f"Connected to database: {DB_PATH}")

    # Create tables 
    logger.info("Creating database tables...")

    cursor.executescript("""
        DROP TABLE IF EXISTS establishments;
        DROP TABLE IF EXISTS inspections;
        DROP TABLE IF EXISTS violations;
        DROP TABLE IF EXISTS ml_features;

        CREATE TABLE establishments (
            license_num     TEXT PRIMARY KEY,
            dba_name        TEXT,
            aka_name        TEXT,
            facility_type   TEXT,
            risk            TEXT,
            address         TEXT,
            city            TEXT,
            state           TEXT,
            zip             TEXT,
            latitude        REAL,
            longitude       REAL
        );

        CREATE TABLE inspections (
            inspection_id   TEXT PRIMARY KEY,
            license_num     TEXT,
            inspection_date TEXT,
            inspection_type TEXT,
            results         TEXT,
            fail_label      INTEGER,
            FOREIGN KEY (license_num) REFERENCES establishments(license_num)
        );

        CREATE TABLE violations (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            inspection_id   TEXT,
            violation       TEXT,
            FOREIGN KEY (inspection_id) REFERENCES inspections(inspection_id)
        );

        CREATE TABLE ml_features (
            inspection_id   TEXT PRIMARY KEY,
            license_num     TEXT,
            inspection_date TEXT,
            inspection_type TEXT,
            facility_type   TEXT,
            risk            TEXT,
            city            TEXT,
            zip             TEXT,
            violation_count INTEGER,
            fail_label      INTEGER
        );
    """)
    logger.info("Tables created successfully!")

    # Load CSVs into database 
    logger.info("Loading establishments...")
    df = pd.read_csv(ESTABLISHMENTS_FILE)
    df.to_sql("establishments", conn, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} establishments")

    logger.info("Loading inspections...")
    df = pd.read_csv(INSPECTIONS_FILE)
    df.to_sql("inspections", conn, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} inspections")

    logger.info("Loading violations...")
    df = pd.read_csv(VIOLATIONS_FILE)
    df.to_sql("violations", conn, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} violations")

    logger.info("Loading ML features...")
    df = pd.read_csv(FEATURES_FILE)
    df.to_sql("ml_features", conn, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} ML feature rows")

    # Verify row counts 
    logger.info("Verifying data in database...")
    for table in ["establishments", "inspections", "violations", "ml_features"]:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        count = cursor.fetchone()[0]
        logger.info(f"  {table}: {count} rows")

    conn.commit()
    conn.close()
    logger.info("Load complete! Database ready for ML model.")
    return True

if __name__ == "__main__":
    load()
