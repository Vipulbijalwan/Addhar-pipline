# Silver to Gold Data Copy Script
# Copies processed data from silver layer to gold layer for analytics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize Spark session
spark = SparkSession.builder.appName("SilverToGoldCopy").getOrCreate()

# Catalog configuration
catalog_name = "addhar"
silver_schema = "silver"
gold_schema = "gold"

# Use the catalog
spark.sql(f"USE CATALOG {catalog_name}")

print(f"Using catalog: {catalog_name}")
print(f"Source schema: {silver_schema}")
print(f"Target schema: {gold_schema}")

# Define silver to gold table mappings
table_mappings = {
    "biometric_data_processed": "biometric_data",
    "demographic_data_processed": "demographic_data_test",
    "enrolment_data_processed": "enrolment_data"
}

print("\n=== Starting Silver to Gold Copy ===")

# Copy each table from silver to gold
for silver_table, gold_table in table_mappings.items():
    try:
        print(f"\nProcessing: {silver_table} -> {gold_table}")
        
        # Read from silver
        silver_df = spark.table(f"{catalog_name}.{silver_schema}.{silver_table}")
        row_count = silver_df.count()
        
        # Write to gold
        silver_df.write \
            .format("delta") \
            .mode("overwrite") \
            .saveAsTable(f"{catalog_name}.{gold_schema}.{gold_table}")
        
        print(f"✓ Copied {row_count:,} rows from {silver_table} to {gold_table}")
        
    except Exception as e:
        print(f"✗ Error copying {silver_table}: {str(e)}")
        raise

print("\n=== Copy Complete ===")
print(f"All silver tables copied to gold layer successfully.")

spark.stop()