# Aadhaar Data Pipeline

## Overview

This repository contains a complete data engineering pipeline for processing Aadhaar enrollment data on Databricks. The pipeline implements a medallion architecture (Bronze → Silver → Gold) to transform raw data into analytics-ready datasets.

## Architecture

```
Raw Data (Bronze)  →  Processed Data (Silver)  →  Analytics Data (Gold)
   addhar.raw      →     addhar.silver         →     addhar.gold
```

### Data Flow

1. **Bronze Layer** (`addhar.raw`): Raw Aadhaar data ingested from external sources
   - `enrolment_data`: Enrollment records
   - `biometric_data`: Biometric information
   - `demographic_data`: Demographic details

2. **Silver Layer** (`addhar.silver`): Cleaned and validated data
   - `enrolment_data_processed`: Cleaned enrollment records
   - `biometric_data_processed`: Validated biometric data
   - `demographic_data_processed`: Standardized demographic information

3. **Gold Layer** (`addhar.gold`): Business-ready analytics tables
   - `enrolment_data`: Final enrollment dataset
   - `biometric_data`: Analytics-ready biometric data
   - `demographic_data_test`: Test demographic dataset

## Files

### 1. `data_copy_and_transform.py`
**Type**: Databricks Notebook  
**Purpose**: Orchestrates the initial data copy and transformation from raw to silver layer

**Features**:
- Reads from `addhar.raw` tables
- Applies data quality checks (null handling, validation)
- Writes processed data to `addhar.silver`
- Supports incremental processing

**Usage**:
```python
# Run all cells in sequence or execute via Databricks Jobs
```

### 2. `data_transform_script.py`
**Type**: Python Script  
**Purpose**: Performs advanced data transformations on Aadhaar datasets

**Features**:
- Spark-based transformations
- Schema validation
- Data type conversions
- Business rule applications
- Error handling and logging

**Usage**:
```bash
# Run as a Databricks Job task
dbutils.notebook.run("/Users/vipultest790@gmail.com/Addhar-pipline/data_transform_script.py")
```

### 3. `silver_to_gold_copy.py`
**Type**: Python Script  
**Purpose**: Copies and aggregates data from silver to gold layer

**Features**:
- Reads from `addhar.silver` tables
- Creates analytics-optimized tables
- Applies final business transformations
- Overwrites gold tables for consistency

**Table Mappings**:
- `biometric_data_processed` → `biometric_data`
- `demographic_data_processed` → `demographic_data_test`
- `enrolment_data_processed` → `enrolment_data`

**Usage**:
```bash
# Run as a Databricks Job task
spark-submit /Users/vipultest790@gmail.com/Addhar-pipline/silver_to_gold_copy.py
```

## Databricks Job Configuration

### Multi-Task Job: "Aadhaar Data Pipeline"

The pipeline is configured as a multi-task job with dependencies:

```
Task 1: copy_and_transform (Notebook)
   ↓
Task 2: transform_data (Python Script)
   ↓
Task 3: copy_to_gold (Python Script)
```

**Job Configuration**:
- **Compute**: Serverless (default_serverless environment)
- **Execution Mode**: Sequential with dependencies
- **Retry Policy**: Configurable per task

## Prerequisites

- Databricks workspace with Unity Catalog enabled
- Access to `addhar` catalog
- Permissions to read from `raw` schema
- Permissions to write to `silver` and `gold` schemas
- Serverless compute enabled

## Setup Instructions

### 1. Clone Repository

```bash
# In Databricks Workspace:
# Workspace → Users → [your-user] → Create → Git folder
# URL: https://github.com/Vipulbijalwan/Addhar-pipline.git
```

### 2. Configure Catalog Access

Ensure you have access to the Unity Catalog:

```sql
-- Check catalog access
SHOW CATALOGS LIKE 'addhar';

-- Verify schemas
USE CATALOG addhar;
SHOW SCHEMAS;
```

### 3. Create Databricks Job

1. Navigate to **Workflows** → **Jobs**
2. Click **Create Job**
3. Add three tasks in sequence:
   - **Task 1**: Notebook task → `data_copy_and_transform.py`
   - **Task 2**: Python script task → `data_transform_script.py` (depends on Task 1)
   - **Task 3**: Python script task → `silver_to_gold_copy.py` (depends on Task 2)
4. Select **Serverless** compute
5. Save and run

## Running the Pipeline

### Option 1: Run via Databricks Job

1. Go to **Workflows** → **Jobs**
2. Find **"Aadhaar Data Pipeline"**
3. Click **"Run now"**

### Option 2: Run Individual Scripts

```python
# In a Databricks notebook:

# Step 1: Copy and transform
dbutils.notebook.run("/Users/vipultest790@gmail.com/Addhar-pipline/data_copy_and_transform.py", timeout_seconds=3600)

# Step 2: Additional transformations
dbutils.notebook.run("/Users/vipultest790@gmail.com/Addhar-pipline/data_transform_script.py", timeout_seconds=3600)

# Step 3: Copy to gold
dbutils.notebook.run("/Users/vipultest790@gmail.com/Addhar-pipline/silver_to_gold_copy.py", timeout_seconds=3600)
```

## Data Quality Checks

The pipeline includes several data quality validations:

- **Null Handling**: Drops rows with critical null values
- **Schema Validation**: Ensures correct data types
- **Row Count Tracking**: Logs record counts at each stage
- **Error Logging**: Captures and reports transformation errors

## Monitoring and Logging

Each script provides detailed logging:

```
=== Starting Data Transformation ===
Using catalog: addhar
Source schema: raw
Target schema: silver

Transforming: enrolment_data -> enrolment_data_processed
✓ Transformed 1,234 rows from enrolment_data to enrolment_data_processed

=== Transformation Complete ===
```

## Performance Considerations

- **Delta Format**: All tables use Delta Lake for ACID transactions
- **Overwrite Mode**: Gold tables are overwritten for consistency
- **Serverless Compute**: Auto-scales based on workload
- **Partitioning**: Consider adding partition columns for large datasets

## Troubleshooting

### Common Issues

**Issue**: "Table not found" error  
**Solution**: Verify catalog and schema names match exactly (`addhar.raw`, `addhar.silver`, `addhar.gold`)

**Issue**: "Permission denied"  
**Solution**: Request access to Unity Catalog schemas from workspace admin

**Issue**: "Python file not found"  
**Solution**: Ensure job paths use `/Users/` prefix, not `/Workspace/Users/`

## Future Enhancements

- [ ] Add incremental processing (CDC)
- [ ] Implement data quality metrics dashboard
- [ ] Add unit tests for transformations
- [ ] Configure alerts for pipeline failures
- [ ] Add data lineage tracking
- [ ] Implement partitioning strategy

## Contributing

1. Create a feature branch
2. Make your changes
3. Test in a development environment
4. Submit a pull request

## License

This project is internal to the organization.

## Contact

**Maintainer**: vipultest790@gmail.com  
**Workspace**: Databricks (workspace ID: 4392575778024758)

---

**Last Updated**: June 18, 2026