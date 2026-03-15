import os

# Paths
BASE_DIR = r"C:\Users\Sachith Lakshan\Downloads\food_pipeline"
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")

# Source file 
RAW_FILE = os.path.join(RAW_DIR, "food-inspections.csv")

# Processed table paths 
ESTABLISHMENTS_FILE = os.path.join(PROCESSED_DIR, "establishments.csv")
INSPECTIONS_FILE = os.path.join(PROCESSED_DIR, "inspections.csv")
VIOLATIONS_FILE = os.path.join(PROCESSED_DIR, "violations.csv")
FEATURES_FILE = os.path.join(PROCESSED_DIR, "ml_features.csv")

# Database 
DB_PATH = os.path.join(BASE_DIR, "food_inspection.db")

# Spark
APP_NAME = "FoodInspectionPipeline"