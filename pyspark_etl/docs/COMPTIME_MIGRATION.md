# COMPTIME System Migration: Informatica to PySpark

This document describes the migration of the COMPTIME system from Informatica PowerCenter 9.6.1 to PySpark.

## Overview

The COMPTIME system processes compensatory time records from flat files and loads them into Oracle tables. This migration replicates the exact transformation logic from the original Informatica mapping.

## Source System Details

### Original Informatica Components

The original system consisted of the following Informatica PowerCenter components located in `XML/COMPTIME`:

| Component Type | Name | Description |
|---------------|------|-------------|
| Source Definition | U0287D01 | Flat file containing compensatory time records |
| Source Definition | PAY_PERIOD | Oracle table for pay period lookup |
| Target Definition | COMP_TIME_DAILY_TBL | Main target table for processed records |
| Target Definition | COUNTER_TBL | Counter tracking table |
| Mapping | m_COMPTIME_Load_COMP_TIME_DAILY_TBL | Main data load mapping |
| Mapping | m_COMPTIME_Build_Message_Counters | Counter and message generation |
| Mapping | m_COMPTIME_Current_Pay_Period | Pay period retrieval |

## Component Mapping

### Source Qualifier (SQ_U0287D01) → PySpark CSV Reader

**Informatica:**
```
Source Qualifier reading flat file with comma delimiter
```

**PySpark Equivalent:**
```python
df = spark.read.csv(
    file_path,
    header=False,
    schema=COMPTIME_SOURCE_SCHEMA,
    sep=",",
)
```

### Expression Transformation (exp_Initial) → PySpark Column Operations

**Informatica Expression:**
```
o_VALID_RECORD_FLAG = DECODE(TRUE, IS_NUMBER(SSN), 1, 0)
o_CURR_PP_FLAG = 'Y'
```

**PySpark Equivalent:**
```python
df_validated = df.withColumn(
    "VALID_RECORD_FLAG",
    when(col("SSN").rlike("^[0-9]{9}$"), lit(1)).otherwise(lit(0)),
).withColumn(
    "CURR_PP_FLAG",
    lit("Y"),
)
```

**Notes:**
- Informatica's `IS_NUMBER()` function checks if a string is numeric
- PySpark uses regex pattern `^[0-9]{9}$` to validate 9-digit SSN format
- This is more precise than the original as it enforces exactly 9 digits

### Filter Transformation (fil_Valid_Records) → PySpark Filter

**Informatica Filter Condition:**
```
VALID_RECORD_FLAG = TRUE
```

**PySpark Equivalent:**
```python
df_valid = df.filter(col("VALID_RECORD_FLAG") == 1)
df_rejected = df.filter(col("VALID_RECORD_FLAG") == 0)
```

### Lookup Transformation (lkp_PAY_PERIOD) → PySpark JDBC Read + Broadcast Join

**Informatica Lookup:**
```
Lookup table: PAY_PERIOD
Lookup condition: CURR_PP_FLAG = in_CURR_PP_FLAG
Output columns: PP_NUM, PP_END_YEAR
```

**PySpark Equivalent:**
```python
pay_period_df = oracle.lookup(
    table_name="PAY_PERIOD",
    lookup_condition="CURR_PP_FLAG = 'Y'",
    output_columns=["PP_NUM", "PP_END_YEAR"],
    cache=True,
)

# Cross join since lookup returns single row for current pay period
df_with_pp = df.crossJoin(broadcast(pay_period_df))
```

**Notes:**
- Informatica lookup caching is replicated using Spark's `cache()` and `broadcast()`
- The lookup returns the current pay period (single row where CURR_PP_FLAG = 'Y')
- Cross join is used since all records get the same pay period values

### Expression Transformation (exp_Convert) → PySpark Date Conversion

**Informatica Expressions:**
```
o_PP_END_DATE = IIF(IS_DATE(PP_END_DATE, 'YYYYMMDD'),
                    TO_DATE(PP_END_DATE, 'YYYYMMDD'))
o_DAILY_DATE_EARNED = IIF(IS_DATE(DAILY_DATE_EARNED, 'YYYYMMDD'),
                          TO_DATE(DAILY_DATE_EARNED, 'YYYYMMDD'))
o_PP_YEAR_NUM = TO_DECIMAL(TO_CHAR(lkp_PP_END_YEAR) || 
                           LPAD(TO_CHAR(lkp_PP_NUM), 2, '0'))
```

**PySpark Equivalent:**
```python
df_converted = df_with_pp.withColumn(
    "PP_END_DATE_CONVERTED",
    when(
        col("PP_END_DATE").rlike("^[0-9]{8}$"),
        to_date(col("PP_END_DATE"), "yyyyMMdd"),
    ).otherwise(lit(None).cast(DateType())),
).withColumn(
    "DAILY_DATE_EARNED_CONVERTED",
    when(
        col("DAILY_DATE_EARNED").rlike("^[0-9]{8}$"),
        to_date(col("DAILY_DATE_EARNED"), "yyyyMMdd"),
    ).otherwise(lit(None).cast(DateType())),
).withColumn(
    "PP_YEAR_NUM",
    concat(
        col("lkp_PP_END_YEAR").cast(StringType()),
        lpad(col("lkp_PP_NUM").cast(StringType()), 2, "0"),
    ).cast(DecimalType(6, 0)),
)
```

**Notes:**
- Informatica's `IS_DATE()` is replicated using regex validation
- Date format 'YYYYMMDD' maps to PySpark's 'yyyyMMdd'
- PP_YEAR_NUM concatenates year and zero-padded pay period number

### Target Definition (COMP_TIME_DAILY_TBL) → PySpark JDBC Writer

**Informatica Target:**
```
Target table: COMP_TIME_DAILY_TBL
Load type: Insert
```

**PySpark Equivalent:**
```python
df.write.format("jdbc").options(
    url=jdbc_url,
    dbtable="COMP_TIME_DAILY_TBL",
    user=username,
    password=password,
    driver="oracle.jdbc.driver.OracleDriver",
    batchsize="10000",
).mode("append").save()
```

## Data Flow Diagram

```
┌─────────────────┐
│   U0287D01      │  (Source Flat File)
│   (CSV File)    │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  SQ_U0287D01    │  → spark.read.csv()
│ (Source Qual.)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   exp_Initial   │  → withColumn("VALID_RECORD_FLAG", ...)
│  (Expression)   │     withColumn("CURR_PP_FLAG", ...)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│fil_Valid_Records│  → filter(col("VALID_RECORD_FLAG") == 1)
│    (Filter)     │
└────────┬────────┘
         │
         ├──────────────────────┐
         │                      │
         ▼                      ▼
┌─────────────────┐    ┌─────────────────┐
│  lkp_PAY_PERIOD │    │   PAY_PERIOD    │
│    (Lookup)     │◄───│  (Oracle Table) │
└────────┬────────┘    └─────────────────┘
         │                      
         │  → crossJoin(broadcast(pay_period_df))
         │
         ▼
┌─────────────────┐
│   exp_Convert   │  → withColumn("PP_END_DATE_CONVERTED", ...)
│  (Expression)   │     withColumn("PP_YEAR_NUM", ...)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    exp_Final    │  → select(...).alias(...)
│  (Expression)   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│COMP_TIME_DAILY  │  → write.jdbc(...).mode("append")
│    _TBL         │
│   (Target)      │
└─────────────────┘
```

## Schema Mapping

### Source File Schema (U0287D01)

| Field | Informatica Type | PySpark Type | Description |
|-------|-----------------|--------------|-------------|
| SSN | string(9) | StringType | Social Security Number |
| NAME | string(30) | StringType | Employee name |
| CURRENT_ACCT | string(6) | StringType | Current account code |
| CURRENT_ORG | string(7) | StringType | Current organization |
| FLSA_STATUS | string(1) | StringType | FLSA status flag |
| COMP_TIME_CUR_BAL | decimal(8,2) | DecimalType(8,2) | Current balance |
| COMP_TIME_YEAR_EARNED | decimal(4,0) | DecimalType(4,0) | Year earned |
| PP_END_DATE | string(8) | StringType | Pay period end date (YYYYMMDD) |
| DAILY_DATE_EARNED | string(8) | StringType | Daily date earned (YYYYMMDD) |
| COMP_TIME_RATE | decimal(6,2) | DecimalType(6,2) | Comp time rate |
| COMP_TIME_HOURS | decimal(8,2) | DecimalType(8,2) | Comp time hours |
| COMP_TIME_UNDEF | decimal(6,0) | DecimalType(6,0) | Undefined field |

### Target Table Schema (COMP_TIME_DAILY_TBL)

| Field | Type | Source |
|-------|------|--------|
| PP_END_YEAR | number(4,0) | lkp_PAY_PERIOD.PP_END_YEAR |
| PP_NUM | number(2,0) | lkp_PAY_PERIOD.PP_NUM |
| PP_YEAR_NUM | number(6,0) | Calculated: PP_END_YEAR || LPAD(PP_NUM, 2, '0') |
| SSN | varchar2(9) | Source file |
| NAME | varchar2(30) | Source file |
| CURRENT_ACCT | varchar2(6) | Source file |
| CURRENT_ORG | varchar2(7) | Source file |
| FLSA_STATUS | varchar2(1) | Source file |
| COMP_TIME_CUR_BAL | number(8,2) | Source file |
| COMP_TIME_YEAR_EARNED | number(4,0) | Source file |
| PP_END_DATE | date | Converted from source (YYYYMMDD → DATE) |
| DAILY_DATE_EARNED | date | Converted from source (YYYYMMDD → DATE) |
| COMP_TIME_RATE | number(6,2) | Source file |
| COMP_TIME_HOURS | number(8,2) | Source file |
| COMP_TIME_UNDEF | number(6,0) | Source file |

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| ORACLE_HOST | Oracle database host | localhost |
| ORACLE_PORT | Oracle database port | 1521 |
| ORACLE_SERVICE_NAME | Oracle service name | ORCL |
| ORACLE_USERNAME | Database username | - |
| ORACLE_PASSWORD | Database password | - |
| ORACLE_SCHEMA | Target schema | HISTDBA |
| SPARK_MASTER | Spark master URL | local[*] |
| COMPTIME_SOURCE_FILE | Path to source CSV file | - |
| ETL_ENVIRONMENT | Environment name (Dev/Test/Prod) | Dev |
| LOG_LEVEL | Logging level | INFO |
| LOG_DIR | Log file directory | /var/log/pyspark_etl |

### Running the Job

```bash
# Using environment variables
export ORACLE_HOST=oracle-db.example.com
export ORACLE_USERNAME=etl_user
export ORACLE_PASSWORD=secret
export COMPTIME_SOURCE_FILE=/data/input/U0287D01.csv

python -m pyspark_etl.jobs.comptime_job

# Using configuration file
python -m pyspark_etl.jobs.comptime_job --config-file config/sample_config.json

# Specifying source file directly
python -m pyspark_etl.jobs.comptime_job --source-file /data/input/U0287D01.csv
```

## Metrics and Logging

The PySpark implementation provides metrics equivalent to Informatica session statistics:

- Source rows read
- Target rows written
- Rejected rows (invalid SSN)
- Error rows
- Job duration

Logs are written to both console and file (if LOG_DIR is configured), similar to Informatica session logs.

## Future Phases

This Phase 1 implementation establishes the foundation for migrating additional systems:

- **Phase 2**: CPM (Career Path Management) system
- **Phase 3**: FDA Leave system
- **Phase 4**: EHRP2BIIS system

The utility classes (`OracleConnector`, `ETLMetrics`, logging framework) created in this phase will be reused across all subsequent migrations.
