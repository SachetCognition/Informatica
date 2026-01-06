# Informatica to PySpark Migration Requirements

## Overview
Migrate the Informatica-based ETL system to PySpark while maintaining data accuracy and improving performance.

## Systems to Migrate

### 1. FDA_Leave System (Pilot)
- **Location**: `XML/FDA_Leave`
- **Mappings**:
  - m_0010_PM_FDA_Verify_File
  - m_0020_PM_FDA_Set_CPM_Calendar
  - m_0025_PM_FDA_Set_Pay_Calendar
  - m_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA
  - m_0100_PM_FDA_Load_TATRAN_To_DB
  - m_0150_PM_FDA_Error_Counter
  - m_0200_PM_FDA_Create_Insert_200_Rows
  - m_0300_PM_FDA_Create_Output_File
  - m_0500_PM_FDA_IO_Counter
  - m_1100_PM_FDA_Send_Email
- **Transformation Types**: Expression, Lookup Procedure, Source Qualifier, Filter, Normalizer, Aggregator
- **Sources**: HI_PM_FDA_TATRAN_TBL, PAY_PERIOD, HI_GENERIC_SRC_TBL
- **Targets**: ERROR_TBL, HI_PM_FDA_TATRAN_TBL, COUNTER_TBL, CPM_CYCLE_TBL, Flat Files

### 2. Pseudossn System
- **Location**: `XML/Pseudossn`
- **Mappings**:
  - m_Pseudossn_Load_Pseudossn_From_SDA_Tbl
  - m_Pseudossn_Load_SDA_Records_Pseudossn_Tbl
  - m_Pseudossn_Update_Timekeeper_Number
  - m_Pseudossn_Verify_Header_Date_Current_Pay_Period
  - m_Pseudossn_Current_Pay_Period
  - m_Pseudossn_Load_Archive_Pseudossn_Tbl_v1
  - m_Pseudossn_Load_Pseudossn_Tbl
  - m_Pseudossn_Verify_Record_Count
  - m_Pseudossn_Counters
- **Transformation Types**: Expression, Lookup Procedure, Source Qualifier, Filter, Sorter, Router, Normalizer, Update Strategy
- **Key Logic**: SSN anonymization with hash-based pseudonymization

### 3. EHRP2BIIS System
- **Location**: `XML/EHRP2BIIS_UPDATE`
- **Mappings**:
  - m_EHRP2BIIS_UPDATE
- **Transformation Types**: Expression, Lookup Procedure, Source Qualifier
- **Key Lookups**: PS_GVT_JOB, PS_GVT_EMPLOYMENT, PS_GVT_PERS_NID, PS_GVT_AWD_DATA, PS_GVT_EE_DATA_TRK, PS_HE_FILL_POS, PS_GVT_CITIZENSHIP, PS_GVT_PERS_DATA, PS_JPM_JP_ITEMS
- **Sources**: NWK_NEW_EHRP_ACTIONS_TBL, PS_GVT_JOB (Oracle)

### 4. CPM System (Most Complex)
- **Location**: `XML/CPM`, `XML/CPM_NIH`, `XML/CPM_OIG`, `XML/CPM_CDC`, `XML/CPM_AFPS`
- **Mappings**:
  - m_CPM_Current_Pay_Period
  - m_CPM_Load_CPM_NEWPAY_STG_ALT_TBL
  - m_CPM_Load_CPM_YTD_Staging_Tables
  - m_CPM_Load_CPM_NEWPAY_STG_YTD_STATE_TBL
  - m_CPM_Load_CPM_MER_Staging_Tables
  - m_CPM_Load_CPM_NEWPAY_STG_TYPE_1_2_TBL
  - m_CPM_Load_CPM_NEWPAY_STG_DETAIL_TBL
  - m_CPM_Build_Message_Counters
  - m_CPM_Load_CPM_PMR_Staging_Tables
  - m_CPM_Load_CPM_PAD_Staging_Tables
  - m_CPM_Load_PMR_To_CPM_NEWPAY_TBL
  - m_CPM_Load_FDR_CPM_NEWPAY_TBL
  - m_CPM_Load_CPM_NEWPAY_STG_TYPE_3_FDR_TBL
  - m_CPM_Load_CPM_NEWPAY_STG_TYPE_3_TBL
- **Transformation Types**: Expression, Lookup Procedure, Source Qualifier, Filter, Normalizer, Aggregator, Router, Joiner, Mapplet
- **VSAM Sources**: YTD_FILE, MER_FILE, PAYMASTER_THREE
- **Staging Tables**: CPM_YTD_DETAIL_STG_TBL, CPM_PM1_STG_TBL, CPM_PM3_STG_TBL, CPM_MER_DETAIL_STG_TBL, CPM_PAD_DETAIL_STG_TBL
- **Agency Outputs**: NIH, OIG, CDC, FDA

## Transformation Mapping to PySpark

| Informatica Type | PySpark Equivalent |
|-----------------|-------------------|
| Source Qualifier | spark.read (JDBC/CSV/Parquet) |
| Expression | DataFrame.withColumn() / UDFs |
| Filter | DataFrame.filter() |
| Lookup Procedure | DataFrame.join() (broadcast for small tables) |
| Aggregator | DataFrame.groupBy().agg() |
| Joiner | DataFrame.join() |
| Router | Multiple filter conditions |
| Sorter | DataFrame.orderBy() |
| Normalizer | DataFrame.explode() / custom UDFs |
| Update Strategy | DataFrame operations + merge |
| Mapplet | Reusable Python functions |
| Target | spark.write (JDBC/CSV/Parquet/Delta) |

## Technical Requirements

1. **Data Sources**:
   - Oracle database connections (JDBC)
   - VSAM file readers (converted to flat files or custom readers)
   - Flat file readers (CSV, fixed-width)

2. **Data Targets**:
   - Oracle database writes (JDBC)
   - Flat file outputs
   - Delta Lake tables (for staging)

3. **Common Utilities**:
   - Pay period lookup functions
   - SSN pseudonymization functions
   - Error handling and logging
   - Counter/metrics tracking
   - Email notification system

4. **Configuration**:
   - Environment-specific connection strings
   - Pay period parameters
   - File paths and naming conventions

## Deliverables

1. PySpark project structure with modular design
2. Common utilities library
3. Individual job implementations for each mapping
4. Configuration management
5. Unit tests for critical transformations
6. Documentation for deployment and operations
