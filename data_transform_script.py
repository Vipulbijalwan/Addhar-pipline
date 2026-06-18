# Aadhaar Data Transform Script
# This script performs data transformation for the Aadhaar dataset
# Updated: Jun 18, 2026

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize Spark session
spark = SparkSession.builder.appName("AadhaarDataTransform").getOrCreate()

# Catalog configuration
catalog_name = "addhar"
source_schema = "raw"
target_schema = "silver"

# Use the catalog
spark.sql(f"USE CATALOG {catalog_name}")

print(f"Using catalog: {catalog_name}")
print(f"Source schema: {source_schema}")
print(f"Target schema: {target_schema}")

# Define table transformations
table_mappings = {
    "enrolment_data": "enrolment_data_processed",
    "biometric_data": "biometric_data_processed",
    "demographic_data": "demographic_data_processed"
}

print("\n=== Starting Data Transformation ===")

# Transform each table
for source_table, target_table in table_mappings.items():
    try:
        print(f"\nTransforming: {source_table} -> {target_table}")
        
        # Read from source
        df = spark.table(f"{catalog_name}.{source_schema}.{source_table}")
        
        # Apply transformations (add your business logic here)
        # Example: Clean nulls, standardize formats, etc.
        transformed_df = df.dropna()
        
        row_count = transformed_df.count()
        
        # Write to target
        transformed_df.write \
            .format("delta") \
            .mode("overwrite") \
            .saveAsTable(f"{catalog_name}.{target_schema}.{target_table}")
        
        print(f"✓ Transformed {row_count:,} rows from {source_table} to {target_table}")
        
    except Exception as e:
        print(f"✗ Error transforming {source_table}: {str(e)}")
        raise

print("\n=== Transformation Complete ===")
print(f"All tables transformed successfully.")

spark.stop()