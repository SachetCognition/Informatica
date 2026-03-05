"""
Environment configuration for the PySpark migration.

Replaces hardcoded paths from Informatica shell scripts:
  - INFA_HOME=/informatica/PowerCenter9.6.1
  - HOME=/home/sa-biisint
  - homedir=/data/BIISINT/bin/EHRP2BIIS
  - logdir="/home/sa-biisint/data/int/log"
"""

import os
from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class Settings:
    """Central configuration for all PySpark ETL jobs."""

    # --- Base directories ---------------------------------------------------
    home_dir: str = field(
        default_factory=lambda: os.environ.get(
            "BIIS_HOME", "/data/BIISINT"
        )
    )
    bin_dir: str = field(
        default_factory=lambda: os.environ.get(
            "BIIS_BIN_DIR", "/data/BIISINT/bin"
        )
    )
    log_dir: str = field(
        default_factory=lambda: os.environ.get(
            "BIIS_LOG_DIR", "/home/sa-biisint/data/int/log"
        )
    )
    data_dir: str = field(
        default_factory=lambda: os.environ.get(
            "BIIS_DATA_DIR", "/data/BIISINT/data/int"
        )
    )

    # --- Sub-directories ----------------------------------------------------
    ehrp2biis_dir: str = field(
        default_factory=lambda: os.environ.get(
            "EHRP2BIIS_DIR", "/data/BIISINT/bin/EHRP2BIIS"
        )
    )
    cpm_out_dir: str = field(
        default_factory=lambda: os.environ.get(
            "CPM_OUT_DIR", "/data/BIISINT/data/int/out/CPM"
        )
    )
    les_out_dir: str = field(
        default_factory=lambda: os.environ.get(
            "LES_OUT_DIR", "/data/BIISINT/data/int/out/LES"
        )
    )
    pseudossn_dir: str = field(
        default_factory=lambda: os.environ.get(
            "PSEUDOSSN_DIR", "/data/BIISINT/data/int/in/Pseudossn"
        )
    )

    # --- Oracle JDBC --------------------------------------------------------
    oracle_jdbc_url: str = field(
        default_factory=lambda: os.environ.get(
            "ORACLE_JDBC_URL", "jdbc:oracle:thin:@//localhost:1521/BIIS"
        )
    )
    oracle_jdbc_driver: str = "oracle.jdbc.OracleDriver"
    oracle_jdbc_jar: str = field(
        default_factory=lambda: os.environ.get(
            "ORACLE_JDBC_JAR", "/opt/oracle/ojdbc8.jar"
        )
    )

    # --- SFTP ---------------------------------------------------------------
    sftp_host: str = field(
        default_factory=lambda: os.environ.get(
            "SFTP_HOST", "m1csv301.hhs.gov"
        )
    )
    sftp_user: str = field(
        default_factory=lambda: os.environ.get(
            "SFTP_USER", "sa-cdirect"
        )
    )
    sftp_key_path: str = field(
        default_factory=lambda: os.environ.get(
            "SFTP_KEY_PATH", "/home/sa-biisint/.ssh/id_rsa"
        )
    )

    # --- Email / notifications ----------------------------------------------
    smtp_host: str = field(
        default_factory=lambda: os.environ.get("SMTP_HOST", "localhost")
    )
    smtp_port: int = field(
        default_factory=lambda: int(os.environ.get("SMTP_PORT", "25"))
    )
    default_mail_recipients: list[str] = field(default_factory=lambda: [
        r.strip()
        for r in os.environ.get(
            "MAIL_RECIPIENTS",
            "peter.chen@hhs.gov,nathan.knight@hhs.gov,marvin.simon@hhs.gov",
        ).split(",")
        if r.strip()
    ])
    mail_from: str = field(
        default_factory=lambda: os.environ.get(
            "MAIL_FROM", "biis-etl@hhs.gov"
        )
    )

    # --- Spark --------------------------------------------------------------
    spark_app_name: str = field(
        default_factory=lambda: os.environ.get(
            "SPARK_APP_NAME", "BIIS_ETL"
        )
    )
    spark_master: str = field(
        default_factory=lambda: os.environ.get(
            "SPARK_MASTER", "local[*]"
        )
    )

    # --- Environment label (replaces $PMRepositoryServiceName check) --------
    environment: str = field(
        default_factory=lambda: os.environ.get("BIIS_ENV", "Prod")
    )

    # --- Helpers ------------------------------------------------------------
    def log_file_path(self, prefix: str) -> str:
        """Return a timestamped log file path, mirroring the shell convention."""
        ts = datetime.now().strftime("%y%m%d%H%M%S")
        return os.path.join(self.log_dir, f"{prefix}_{ts}.log")

    @property
    def env_label(self) -> str:
        """Return a short label used in email subjects."""
        mapping = {"Dev": "Dev: ", "Test": "Test: ", "Prod": "Prod: "}
        return mapping.get(self.environment, "")


# Module-level singleton for convenience
settings = Settings()
