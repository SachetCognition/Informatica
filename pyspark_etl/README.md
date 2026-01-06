# PySpark ETL Framework - Informatica Migration

This PySpark ETL framework is a migration of the Informatica PowerCenter ETL system that processes payroll and HR data for HHS agencies.

## Overview

The framework migrates four major Informatica subsystems to PySpark:

1. **FDA_Leave** - FDA leave/payroll processing (pilot migration)
2. **Pseudossn** - SSN anonymization with hash-based pseudonymization
3. **EHRP2BIIS** - PeopleSoft to BIIS integration
4. **CPM** - Central Personnel Management with multi-agency distribution

## Project Structure

```
pyspark_etl/
├── __init__.py
├── config/
│   ├── __init__.py
│   └── settings.py          # Configuration management
├── utils/
│   ├── __init__.py
│   ├── spark_utils.py       # Spark session and I/O utilities
│   ├── transformations.py   # Informatica transformation mappings
│   ├── pay_period.py        # Pay period utilities
│   ├── pseudossn.py         # SSN anonymization utilities
│   ├── error_handling.py    # Error handling and logging
│   ├── counters.py          # Record counting utilities
│   └── email_utils.py       # Email notification utilities
└── jobs/
    ├── __init__.py
    ├── base_job.py          # Base ETL job class
    ├── fda_leave/           # FDA Leave system jobs
    ├── pseudossn/           # Pseudossn system jobs
    ├── ehrp2biis/           # EHRP2BIIS system jobs
    └── cpm/                 # CPM system jobs
```

## Transformation Mapping

The following Informatica transformations are mapped to PySpark equivalents:

| Informatica Transformation | PySpark Equivalent |
|---------------------------|-------------------|
| Source Qualifier | `spark.read.jdbc()` / `spark.read.text()` |
| Expression | `DataFrame.withColumn()` |
| Filter | `DataFrame.filter()` |
| Lookup | `DataFrame.join()` with broadcast |
| Aggregator | `DataFrame.groupBy().agg()` |
| Joiner | `DataFrame.join()` |
| Router | Multiple `DataFrame.filter()` calls |
| Sorter | `DataFrame.orderBy()` |
| Normalizer | `DataFrame.explode()` |
| Update Strategy | Custom column with INSERT/UPDATE/DELETE flags |
| Sequence Generator | `row_number()` window function |
| Target | `DataFrame.write.jdbc()` / `DataFrame.write.text()` |

## Usage

### Running a Workflow

Each workflow can be run as a standalone script:

```bash
# FDA Leave Workflow
python -m pyspark_etl.jobs.fda_leave.fda_leave_workflow \
    --pp-num 12 \
    --pp-year 2025 \
    --env prod

# Pseudossn Workflow
python -m pyspark_etl.jobs.pseudossn.pseudossn_workflow \
    --pp-num 12 \
    --pp-year 2025 \
    --env prod

# EHRP2BIIS Workflow
python -m pyspark_etl.jobs.ehrp2biis.ehrp2biis_workflow \
    --pp-num 12 \
    --pp-year 2025 \
    --agency HHS \
    --env prod

# CPM Workflow
python -m pyspark_etl.jobs.cpm.cpm_workflow \
    --pp-num 12 \
    --pp-year 2025 \
    --agencies NIH,OIG,CDC,FDA \
    --env prod
```

### Programmatic Usage

```python
from pyspark_etl.jobs.fda_leave import FDALeaveWorkflow
from pyspark_etl.config.settings import get_settings

settings = get_settings("prod")
workflow = FDALeaveWorkflow(
    settings=settings,
    pp_num=12,
    pp_year=2025
)
success = workflow.run()
```

## Configuration

Configuration is managed through environment variables and the `Settings` class:

```python
# Environment variables
SPARK_MASTER=local[*]
SPARK_APP_NAME=pyspark_etl
DB_HOST=localhost
DB_PORT=1521
DB_SERVICE=ORCL
DB_USER=etl_user
DB_PASSWORD=secret
INPUT_PATH=/data/input
OUTPUT_PATH=/data/output
STAGING_PATH=/data/staging
```

## Key Features

### Pay Period Management
The `PayPeriodUtils` class provides consistent pay period handling across all workflows, including lookup, validation, and date calculations.

### SSN Pseudonymization
The `PseudoSSNUtils` class handles SSN anonymization using SHA-256 hashing, with lookup tables for bidirectional mapping.

### Error Handling
The `ErrorHandler` class provides centralized error logging, tracking, and database persistence for audit purposes.

### Counter Tracking
The `CounterTracker` class tracks record counts throughout the ETL process for reconciliation and monitoring.

### Email Notifications
The `EmailNotifier` class sends job completion notifications with status and counter summaries.

## Data Flow

### FDA Leave System
```
Input File → Verify → Set Calendar → Load TATRAN → Create Output → Counters → Email
```

### Pseudossn System
```
Input File → Verify Header → Load PseudoSSN → Update Timekeeper → Email
```

### EHRP2BIIS System
```
PeopleSoft Tables → Load PS Data → Transform EHRP → Update BIIS → Email
```

### CPM System
```
YTD File → Load YTD ─┐
                     ├→ Consolidate NEWPAY → Distribute (NIH/OIG/CDC/FDA) → Email
MER File → Load MER ─┘
```

## Testing

For data reconciliation between Informatica and PySpark outputs:

1. Run both systems in parallel with the same input data
2. Compare record counts at each transformation stage
3. Compare output files byte-by-byte or field-by-field
4. Validate business logic results match

## Dependencies

- PySpark 3.x
- Delta Lake (for staging tables)
- Oracle JDBC driver (for database connectivity)
- Python 3.8+

## Migration Notes

### Key Differences from Informatica

1. **Parallel Processing**: PySpark automatically parallelizes operations across the cluster
2. **Lazy Evaluation**: Transformations are not executed until an action is called
3. **Immutable DataFrames**: Each transformation creates a new DataFrame
4. **Broadcast Joins**: Small lookup tables should be broadcast for performance

### Performance Considerations

1. Use broadcast joins for lookup tables under 10MB
2. Partition large tables by pay period for efficient filtering
3. Cache frequently accessed DataFrames
4. Use Delta Lake for ACID transactions on staging tables
