"""
PseudoSSN utilities for SSN anonymization.

This module provides functions for SSN pseudonymization using hash-based
anonymization, as well as lookup functions for converting between
real SSNs and pseudo SSNs.
"""

import hashlib
from typing import Optional, Dict
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from pyspark_etl.config.settings import Settings, get_settings


class PseudoSSNUtils:
    """Utility class for SSN pseudonymization operations."""
    
    PSEUDOSSN_TABLE = "PSEUDOSSN_TBL"
    PSEUDOSSN_FROM_SDA_TABLE = "PSEUDOSSN_FROM_SDA_TBL"
    PSEUDOSSN_ARCHIVE_TABLE = "PSEUDOSSN_ARCHIVE_TBL"
    
    def __init__(self, spark: SparkSession, settings: Optional[Settings] = None):
        """
        Initialize PseudoSSNUtils.
        
        Args:
            spark: SparkSession instance
            settings: Optional Settings object
        """
        self.spark = spark
        self.settings = settings or get_settings()
        self._pseudossn_df: Optional[DataFrame] = None
        self._ssn_to_pseudo_map: Optional[Dict[str, str]] = None
        self._pseudo_to_ssn_map: Optional[Dict[str, str]] = None
    
    def get_pseudossn_table(self, force_reload: bool = False) -> DataFrame:
        """
        Get the PseudoSSN reference table.
        
        Args:
            force_reload: If True, reload from database even if cached
            
        Returns:
            DataFrame containing PseudoSSN mappings
        """
        if self._pseudossn_df is None or force_reload:
            from pyspark_etl.utils.spark_utils import read_jdbc
            self._pseudossn_df = read_jdbc(
                self.PSEUDOSSN_TABLE,
                self.settings,
                use_source_db=False  # PseudoSSN table is typically in target DB
            ).cache()
        return self._pseudossn_df
    
    def _build_lookup_maps(self) -> None:
        """Build in-memory lookup maps for SSN conversions."""
        if self._ssn_to_pseudo_map is None:
            pseudossn_df = self.get_pseudossn_table()
            
            # Collect the mappings
            mappings = pseudossn_df.select(
                "REAL_SSN", "PSEUDOSSN"
            ).collect()
            
            self._ssn_to_pseudo_map = {
                row["REAL_SSN"]: row["PSEUDOSSN"] for row in mappings
            }
            self._pseudo_to_ssn_map = {
                row["PSEUDOSSN"]: row["REAL_SSN"] for row in mappings
            }
    
    def get_pseudo_ssn(self, real_ssn: str) -> Optional[str]:
        """
        Get the pseudo SSN for a real SSN.
        
        Args:
            real_ssn: The real SSN to look up
            
        Returns:
            The pseudo SSN or None if not found
        """
        self._build_lookup_maps()
        return self._ssn_to_pseudo_map.get(real_ssn)
    
    def get_real_ssn(self, pseudo_ssn: str) -> Optional[str]:
        """
        Get the real SSN for a pseudo SSN.
        
        Args:
            pseudo_ssn: The pseudo SSN to look up
            
        Returns:
            The real SSN or None if not found
        """
        self._build_lookup_maps()
        return self._pseudo_to_ssn_map.get(pseudo_ssn)
    
    def generate_pseudo_ssn(self, real_ssn: str, salt: str = "") -> str:
        """
        Generate a pseudo SSN using hash-based anonymization.
        
        This is used for new SSNs that don't have an existing mapping.
        
        Args:
            real_ssn: The real SSN to anonymize
            salt: Optional salt for the hash
            
        Returns:
            Generated pseudo SSN
        """
        # Use SHA-256 hash and take first 9 digits
        hash_input = f"{salt}{real_ssn}".encode('utf-8')
        hash_value = hashlib.sha256(hash_input).hexdigest()
        
        # Convert hex to numeric and take 9 digits
        numeric_hash = int(hash_value[:16], 16)
        pseudo_ssn = str(numeric_hash)[-9:].zfill(9)
        
        return pseudo_ssn
    
    def add_pseudo_ssn_column(
        self,
        df: DataFrame,
        ssn_column: str,
        output_column: str = "PSEUDOSSN",
        use_lookup: bool = True
    ) -> DataFrame:
        """
        Add a pseudo SSN column to a DataFrame.
        
        Args:
            df: Input DataFrame
            ssn_column: Name of the column containing real SSNs
            output_column: Name for the output pseudo SSN column
            use_lookup: If True, use lookup table; otherwise generate hash
            
        Returns:
            DataFrame with pseudo SSN column added
        """
        if use_lookup:
            # Use lookup join
            pseudossn_df = self.get_pseudossn_table().select(
                F.col("REAL_SSN").alias("_lookup_ssn"),
                F.col("PSEUDOSSN").alias(output_column)
            )
            
            result_df = df.join(
                F.broadcast(pseudossn_df),
                df[ssn_column] == pseudossn_df["_lookup_ssn"],
                "left"
            ).drop("_lookup_ssn")
        else:
            # Use hash-based generation
            pseudo_ssn_udf = self._create_pseudo_ssn_udf()
            result_df = df.withColumn(output_column, pseudo_ssn_udf(F.col(ssn_column)))
        
        return result_df
    
    def add_real_ssn_column(
        self,
        df: DataFrame,
        pseudo_ssn_column: str,
        output_column: str = "REAL_SSN"
    ) -> DataFrame:
        """
        Add a real SSN column to a DataFrame by looking up pseudo SSNs.
        
        Args:
            df: Input DataFrame
            pseudo_ssn_column: Name of the column containing pseudo SSNs
            output_column: Name for the output real SSN column
            
        Returns:
            DataFrame with real SSN column added
        """
        pseudossn_df = self.get_pseudossn_table().select(
            F.col("PSEUDOSSN").alias("_lookup_pseudo"),
            F.col("REAL_SSN").alias(output_column)
        )
        
        result_df = df.join(
            F.broadcast(pseudossn_df),
            df[pseudo_ssn_column] == pseudossn_df["_lookup_pseudo"],
            "left"
        ).drop("_lookup_pseudo")
        
        return result_df
    
    def _create_pseudo_ssn_udf(self, salt: str = ""):
        """
        Create a UDF for generating pseudo SSNs.
        
        Args:
            salt: Salt for the hash function
            
        Returns:
            UDF that generates pseudo SSNs
        """
        @F.udf(StringType())
        def generate_pseudo(ssn):
            if ssn is None:
                return None
            hash_input = f"{salt}{ssn}".encode('utf-8')
            hash_value = hashlib.sha256(hash_input).hexdigest()
            numeric_hash = int(hash_value[:16], 16)
            return str(numeric_hash)[-9:].zfill(9)
        
        return generate_pseudo
    
    def validate_ssn_format(self, ssn: str) -> bool:
        """
        Validate SSN format.
        
        Args:
            ssn: SSN string to validate
            
        Returns:
            True if valid format, False otherwise
        """
        if ssn is None or len(ssn) != 9:
            return False
        
        return ssn.isdigit()
    
    def mask_ssn(self, ssn: str, mask_char: str = "X") -> str:
        """
        Mask an SSN for display purposes.
        
        Args:
            ssn: SSN to mask
            mask_char: Character to use for masking
            
        Returns:
            Masked SSN (e.g., "XXX-XX-1234")
        """
        if ssn is None or len(ssn) < 4:
            return mask_char * 9
        
        return f"{mask_char * 3}-{mask_char * 2}-{ssn[-4:]}"
    
    def check_for_duplicates(self, df: DataFrame, ssn_column: str) -> DataFrame:
        """
        Check for duplicate SSNs in a DataFrame.
        
        Args:
            df: Input DataFrame
            ssn_column: Name of the SSN column
            
        Returns:
            DataFrame containing duplicate SSNs and their counts
        """
        return df.groupBy(ssn_column).count().filter(F.col("count") > 1)
    
    def load_pseudossn_from_sda(
        self,
        input_df: DataFrame,
        pp_num: int,
        pp_year: int
    ) -> DataFrame:
        """
        Process PseudoSSN data from SDA file.
        
        Args:
            input_df: Input DataFrame from SDA file
            pp_num: Pay period number
            pp_year: Pay period year
            
        Returns:
            Processed DataFrame ready for loading
        """
        # Add processing columns
        result_df = input_df.withColumn(
            "PP_NUM", F.lit(pp_num)
        ).withColumn(
            "PP_YEAR", F.lit(pp_year)
        ).withColumn(
            "LOAD_DATE", F.current_timestamp()
        )
        
        return result_df
    
    def archive_pseudossn_table(self) -> int:
        """
        Archive the current PseudoSSN table.
        
        Returns:
            Number of records archived
        """
        from pyspark_etl.utils.spark_utils import write_jdbc
        
        pseudossn_df = self.get_pseudossn_table()
        
        # Add archive timestamp
        archive_df = pseudossn_df.withColumn(
            "ARCHIVE_DATE", F.current_timestamp()
        )
        
        # Write to archive table
        write_jdbc(
            archive_df,
            self.PSEUDOSSN_ARCHIVE_TABLE,
            self.settings,
            mode="append"
        )
        
        return archive_df.count()


def create_ssn_validation_udf():
    """
    Create a UDF for SSN validation.
    
    Returns:
        UDF that validates SSN format
    """
    @F.udf(StringType())
    def validate_ssn(ssn):
        if ssn is None:
            return "MISSING_SSN"
        
        ssn_clean = ssn.strip()
        
        if len(ssn_clean) != 9:
            return "INVALID_LENGTH"
        
        if not ssn_clean.isdigit():
            return "NON_NUMERIC"
        
        # Check for invalid patterns
        if ssn_clean == "000000000":
            return "ALL_ZEROS"
        
        if ssn_clean[:3] == "000":
            return "INVALID_AREA"
        
        if ssn_clean[3:5] == "00":
            return "INVALID_GROUP"
        
        if ssn_clean[5:] == "0000":
            return "INVALID_SERIAL"
        
        return "VALID"
    
    return validate_ssn
