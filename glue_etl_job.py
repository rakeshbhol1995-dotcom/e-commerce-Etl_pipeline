import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# 1. Setup
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# ==========================================
# 2. CONFIGURATION (Folder name add hela)
# ==========================================

# INPUT: Folder '01_Bronze_Raw' bhitare thiba data.csv
INPUT_PATH = "s3://bunty-enterprise-bronze-2026/01_Bronze_Raw/data.csv"

# OUTPUT: Silver bucket re save heba
OUTPUT_PATH = "s3://bunty-enterprise-silver-2026/cleaned_ecommerce_data/"

# ==========================================
# 3. PROCESSING LOGIC
# ==========================================

try:
    print(f"Reading file from: {INPUT_PATH}")
    
    # Header=True mane first line column name
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(INPUT_PATH)

    # Count check (Just to verify data)
    row_count = df.count()
    print(f"Bhai, total {row_count} rows milila!")

    # CLEAN: Null rows hataiba
    cleaned_df = df.dropna()

    # WRITE: Silver layer re save kara
    print(f"Writing data to: {OUTPUT_PATH}")
    cleaned_df.write.mode("overwrite").parquet(OUTPUT_PATH)

    print("SUCCESS: Bhai Bunty, Job complete hela!")

except Exception as e:
    print(f"ERROR: Kichhi gote gadbad hela -> {str(e)}")
    raise e

job.commit()
