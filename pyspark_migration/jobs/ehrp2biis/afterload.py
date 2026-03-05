"""
EHRP2BIIS Afterload — replaces ehrp2biis_afterload.sql.

Executes the post-processing steps after the EHRP2BIIS update:
  Step 04: Update NWK_ACTION_SECONDARY_TBL (clear retained step codes)
  Step 05: Update sequence numbers
  Step 06: Run formatting procedures
  Step 07: Update PROCESS_TABLE
  Step 08: Check/update WIP status
  Step 09: Copy new data to ACTION_PRIMARY_ALL / SECONDARY_ALL / REMARKS_ALL
  Step 10: Handle cancelled actions
  Step 11: Truncate staging table
"""

import logging

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)


def run_afterload(conn: OracleConnection) -> bool:
    """
    Execute all EHRP2BIIS afterload steps.

    Returns ``True`` on success.
    """
    logger.info("Starting EHRP2BIIS afterload processing")

    try:
        # Step 04: Clear retained step codes for today's load
        logger.info("Step 04: Updating NWK_ACTION_SECONDARY_TBL retained codes")
        conn.execute_sql("""
            UPDATE NKNIGHT.NWK_ACTION_SECONDARY_TBL a
            SET a.RETND1_STEP_CD = NULL
            WHERE a.EVENT_ID IN (
                SELECT b.EVENT_ID
                FROM NKNIGHT.NWK_ACTION_PRIMARY_TBL b
                WHERE b.LOAD_DATE = TRUNC(SYSDATE)
                  AND b.EVENT_ID < 9000000000
            )
            AND a.RETND1_STEP_CD = '0.0000000000000'
        """)

        # Step 05: Update sequence numbers
        logger.info("Step 05: Compiling and running sequence number update")
        conn.execute_sql(
            "ALTER PROCEDURE UPDATE_SEQUENCE_NUMBER_TBL_P COMPILE"
        )
        conn.execute_procedure("UPDATE_SEQUENCE_NUMBER_TBL_P")

        # Step 06: Run formatting procedures
        logger.info("Step 06: Running formatting procedures")
        for proc in [
            "HISTDBA.UPDT_ERP2BIIS_CRE8_REMARKS01_P",
            "HISTDBA.UPDATE_ERP2BIIS_NO900S01_P",
            "HISTDBA.ERP2BIIS_CRE8_REMARKS_900S01",
            "HISTDBA.UPDATE_ERP2BIIS_900SONLY01_P",
            "HISTDBA.UPDT_ORIG_CANCELLED_TRANS01_P",
        ]:
            logger.info("  Executing %s", proc)
            conn.execute_procedure(proc)

        # Step 07: Update PROCESS_TABLE
        logger.info("Step 07: Updating PROCESS_TABLE")
        conn.execute_sql("UPDATE HISTDBA.PROCESS_TABLE SET P_STARTDT = NULL")
        conn.execute_sql("""
            UPDATE HISTDBA.PROCESS_TABLE
            SET P_STARTDT = (
                SELECT EFFDT FROM (
                    SELECT a.BIIS_EVENT_ID, a.EMPLID, a.EMPL_RCD,
                           a.EFFDT, a.EFFSEQ, b.DEPTID,
                           a.GVT_WIP_STATUS, b.GVT_WIP_STATUS AS NEW_STATUS
                    FROM NKNIGHT.EHRP_RECS_TRACKING_TBL a,
                         EHRP.PS_GVT_JOB b
                    WHERE a.EMPLID = b.EMPLID
                      AND a.EMPL_RCD = b.EMPL_RCD
                      AND a.EFFDT = b.EFFDT
                      AND a.EFFSEQ = b.EFFSEQ
                      AND a.GVT_WIP_STATUS <> b.GVT_WIP_STATUS
                      AND a.CHANGED_WIP_STATUS IS NULL
                    ORDER BY a.EFFDT, a.BIIS_EVENT_ID
                ) WHERE ROWNUM < 2
            )
        """)
        conn.execute_sql("""
            UPDATE HISTDBA.PROCESS_TABLE
            SET P_STARTDT = TRUNC(SYSDATE) + 10000
            WHERE P_STARTDT IS NULL
        """)

        # Step 08: Check WIP status
        logger.info("Step 08: Checking WIP status")
        conn.execute_sql(
            "ALTER PROCEDURE CHK_EHRP2BIIS_WIP_STATUS_P COMPILE"
        )
        conn.execute_procedure("CHK_EHRP2BIIS_WIP_STATUS_P")

        # Step 09: Copy to ALL tables
        logger.info("Step 09: Copying data to ALL tables")
        conn.execute_sql("""
            INSERT INTO HISTDBA.ACTION_PRIMARY_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_PRIMARY_TBL
            WHERE LOAD_DATE = TRUNC(SYSDATE)
        """)
        conn.execute_sql("""
            INSERT INTO HISTDBA.ACTION_SECONDARY_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_SECONDARY_TBL
            WHERE EVENT_ID IN (
                SELECT EVENT_ID FROM NKNIGHT.NWK_ACTION_PRIMARY_TBL
                WHERE LOAD_DATE = TRUNC(SYSDATE)
            )
        """)
        conn.execute_sql("""
            INSERT INTO HISTDBA.ACTION_REMARKS_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_REMARKS_TBL
            WHERE EVENT_ID IN (
                SELECT EVENT_ID FROM NKNIGHT.NWK_ACTION_PRIMARY_TBL
                WHERE LOAD_DATE = TRUNC(SYSDATE)
            )
        """)

        # Gather run counts
        conn.execute_procedure("HISTDBA.GATHER_EHRP2BIIS_RUNCOUNTS_P", [None])

        # Step 10: Handle cancelled actions
        logger.info("Step 10: Handling cancelled actions")
        cancelled_filter = """
            SELECT B.BIIS_EVENT_ID
            FROM NKNIGHT.EHRP_RECS_TRACKING_TBL B
            WHERE B.BIIS_WIP_STATUS_CHANGED_DT = TRUNC(SYSDATE)
        """
        conn.execute_sql(f"""
            DELETE FROM HISTDBA.ACTION_SECONDARY_ALL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)
        conn.execute_sql(f"""
            DELETE FROM HISTDBA.ACTION_REMARKS_ALL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)
        conn.execute_sql(f"""
            DELETE FROM HISTDBA.ACTION_PRIMARY_ALL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)

        # Re-insert from NWK tables for changed records
        conn.execute_sql(f"""
            INSERT INTO HISTDBA.ACTION_PRIMARY_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_PRIMARY_TBL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)
        conn.execute_sql(f"""
            INSERT INTO HISTDBA.ACTION_SECONDARY_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_SECONDARY_TBL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)
        conn.execute_sql(f"""
            INSERT INTO HISTDBA.ACTION_REMARKS_ALL
            SELECT * FROM NKNIGHT.NWK_ACTION_REMARKS_TBL
            WHERE EVENT_ID IN ({cancelled_filter})
        """)

        # Step 11: Truncate staging
        logger.info("Step 11: Truncating NWK_NEW_EHRP_ACTIONS_TBL")
        conn.execute_sql(
            "TRUNCATE TABLE NKNIGHT.NWK_NEW_EHRP_ACTIONS_TBL"
        )

        logger.info("EHRP2BIIS afterload completed successfully.")
        return True

    except Exception:
        logger.exception("EHRP2BIIS afterload failed.")
        return False
