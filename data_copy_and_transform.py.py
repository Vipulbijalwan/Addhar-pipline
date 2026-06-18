# Databricks notebook source
# DBTITLE 1,Aadhaar Data Copy and Transform
# MAGIC %md
# MAGIC # Aadhaar Data Copy and Transform
# MAGIC
# MAGIC This notebook copies and transforms Aadhaar data from raw to silver layer.

# COMMAND ----------

# DBTITLE 1,Configuration
# Catalog configuration
catalog_name = "addhar"
raw_schema = "raw"
silver_schema = "silver"

print(f"Catalog: {catalog_name}")
print(f"Source: {raw_schema}")
print(f"Target: {silver_schema}")

# COMMAND ----------

# DBTITLE 1,Validate Silver Schema
# Check if silver schema exists
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{silver_schema}")
print(f"Schema {silver_schema} is ready")

# COMMAND ----------

# DBTITLE 1,Copy and Transform Data
# Define table mappings
tables = ["enrolment_data", "biometric_data", "demographic_data"]

for table in tables:
    print(f"Processing {table}...")
    
    # Read from raw
    df = spark.table(f"{catalog_name}.{raw_schema}.{table}")
    
    # Apply transformations (add your logic here)
    transformed_df = df.dropna()  # Example: drop nulls
    
    # Write to silver
    transformed_df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"{catalog_name}.{silver_schema}.{table}_processed")
    
    print(f"✓ Completed {table}")

print("\nAll tables processed successfully!")

# COMMAND ----------


