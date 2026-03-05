"""
Oracle connection management for the PySpark migration.

Replaces the credential-file-reading pattern from the shell scripts::

    loin=`cat $HOME/.use`
    ps1=`cat $HOME/.pw`
    loin2=`cat $HOME/.use1`
    ps2=`cat $HOME/.pw1`

Provides both:
  * PySpark JDBC ``options`` dicts for ``spark.read.format("jdbc")``
  * Native ``oracledb`` connections for running DDL / stored procedures
"""

import os
from dataclasses import dataclass, field
from typing import Optional

import oracledb
from pyspark.sql import SparkSession

from pyspark_migration.config.settings import settings


# ---------------------------------------------------------------------------
# Credential helpers
# ---------------------------------------------------------------------------

def _read_credential_file(path: str) -> str:
    """Read a single-line credential file (trimmed)."""
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read().strip()


def _env_or_file(env_var: str, file_path: str) -> str:
    """Return the value of *env_var* if set, otherwise read *file_path*."""
    value = os.environ.get(env_var)
    if value:
        return value
    return _read_credential_file(file_path)


# ---------------------------------------------------------------------------
# Connection dataclass
# ---------------------------------------------------------------------------

@dataclass
class OracleConnection:
    """Encapsulates credentials and URL for one Oracle connection."""

    username: str
    password: str
    jdbc_url: str = field(default_factory=lambda: settings.oracle_jdbc_url)
    jdbc_driver: str = field(default_factory=lambda: settings.oracle_jdbc_driver)

    # -- PySpark JDBC helpers ------------------------------------------------

    @property
    def jdbc_options(self) -> dict[str, str]:
        """Return a dict suitable for ``spark.read.format('jdbc').options(**...)``."""
        return {
            "url": self.jdbc_url,
            "user": self.username,
            "password": self.password,
            "driver": self.jdbc_driver,
        }

    def read_table(self, spark: SparkSession, table: str, **extra_opts: str):
        """Convenience: read an Oracle table into a DataFrame."""
        opts = {**self.jdbc_options, "dbtable": table, **extra_opts}
        return spark.read.format("jdbc").options(**opts).load()

    def read_query(self, spark: SparkSession, query: str, **extra_opts: str):
        """Convenience: read an Oracle query into a DataFrame."""
        opts = {**self.jdbc_options, "dbtable": f"({query})", **extra_opts}
        return spark.read.format("jdbc").options(**opts).load()

    def write_table(
        self,
        df,
        table: str,
        mode: str = "append",
        **extra_opts: str,
    ):
        """Write a DataFrame to an Oracle table."""
        opts = {**self.jdbc_options, "dbtable": table, **extra_opts}
        df.write.format("jdbc").options(**opts).mode(mode).save()

    # -- Native oracledb helpers ---------------------------------------------

    def native_connection(self) -> oracledb.Connection:
        """Return an ``oracledb.Connection`` for running DDL / procedures."""
        dsn = self.jdbc_url
        # Convert JDBC URL -> oracledb DSN
        # jdbc:oracle:thin:@//host:port/service
        if dsn.startswith("jdbc:oracle:thin:@"):
            dsn = dsn[len("jdbc:oracle:thin:@"):]
        return oracledb.connect(user=self.username, password=self.password, dsn=dsn)

    def execute_sql(self, sql: str, params: Optional[dict] = None) -> list:
        """Execute arbitrary SQL and return rows (if any)."""
        conn = self.native_connection()
        try:
            cur = conn.cursor()
            cur.execute(sql, params or {})
            if cur.description:
                rows = cur.fetchall()
            else:
                rows = []
            conn.commit()
            return rows
        finally:
            conn.close()

    def execute_procedure(self, proc_name: str, args: Optional[list] = None):
        """Call an Oracle stored procedure."""
        conn = self.native_connection()
        try:
            cur = conn.cursor()
            cur.callproc(proc_name, args or [])
            conn.commit()
        finally:
            conn.close()

    def execute_script(self, script_path: str):
        """Execute a multi-statement SQL script file."""
        with open(script_path, "r", encoding="utf-8") as fh:
            script = fh.read()

        conn = self.native_connection()
        try:
            cur = conn.cursor()
            # Split on semicolons but skip empty / comment-only blocks
            for stmt in script.split(";"):
                stmt = stmt.strip()
                if not stmt or stmt.startswith("--"):
                    continue
                # Skip SQL*Plus directives (SPOOL, PROMPT, SET, COL, etc.)
                first_word = stmt.split()[0].upper() if stmt.split() else ""
                if first_word in (
                    "SPOOL", "PROMPT", "SET", "COL", "SHOW",
                    "TIMING", "PAGESIZE", "ECHO", "FEEDBACK",
                ):
                    continue
                cur.execute(stmt)
            conn.commit()
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Factory functions
# ---------------------------------------------------------------------------

_HOME = os.environ.get("SA_BIISINT_HOME", "/home/sa-biisint")


def get_primary_connection() -> OracleConnection:
    """Primary connection (loin / ps1 from .use / .pw)."""
    return OracleConnection(
        username=_env_or_file("ORACLE_USER", os.path.join(_HOME, ".use")),
        password=_env_or_file("ORACLE_PASSWORD", os.path.join(_HOME, ".pw")),
    )


def get_secondary_connection() -> OracleConnection:
    """Secondary connection (loin2 / ps2 from .use1 / .pw1)."""
    return OracleConnection(
        username=_env_or_file("ORACLE_USER2", os.path.join(_HOME, ".use1")),
        password=_env_or_file("ORACLE_PASSWORD2", os.path.join(_HOME, ".pw1")),
    )
