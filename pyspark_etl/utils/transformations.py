"""
Transformation utilities that map Informatica transformations to PySpark operations.

This module provides functions that replicate Informatica transformation behavior
using PySpark DataFrame operations.
"""

from typing import Optional, List, Dict, Any, Callable, Union
from pyspark.sql import DataFrame, Column
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StringType, IntegerType, DecimalType, DateType
from pyspark.sql.window import Window


def apply_expression(
    df: DataFrame,
    expressions: Dict[str, Union[Column, str]],
    drop_original: bool = False
) -> DataFrame:
    """
    Apply expression transformations (equivalent to Informatica Expression transformation).
    
    Args:
        df: Input DataFrame
        expressions: Dictionary mapping new column names to expressions (Column or SQL string)
        drop_original: If True, drop columns that are being replaced
        
    Returns:
        DataFrame with new/modified columns
    """
    result_df = df
    
    for col_name, expr in expressions.items():
        if drop_original and col_name in df.columns:
            result_df = result_df.drop(col_name)
        
        if isinstance(expr, str):
            result_df = result_df.withColumn(col_name, F.expr(expr))
        else:
            result_df = result_df.withColumn(col_name, expr)
    
    return result_df


def apply_filter(
    df: DataFrame,
    condition: Union[Column, str]
) -> DataFrame:
    """
    Apply filter transformation (equivalent to Informatica Filter transformation).
    
    Args:
        df: Input DataFrame
        condition: Filter condition (Column or SQL string)
        
    Returns:
        Filtered DataFrame
    """
    if isinstance(condition, str):
        return df.filter(F.expr(condition))
    return df.filter(condition)


def apply_lookup(
    df: DataFrame,
    lookup_df: DataFrame,
    lookup_keys: Dict[str, str],
    lookup_columns: List[str],
    lookup_prefix: str = "",
    broadcast_lookup: bool = True,
    default_values: Optional[Dict[str, Any]] = None
) -> DataFrame:
    """
    Apply lookup transformation (equivalent to Informatica Lookup transformation).
    
    Args:
        df: Input DataFrame
        lookup_df: Lookup table DataFrame
        lookup_keys: Dictionary mapping source columns to lookup columns
        lookup_columns: Columns to retrieve from lookup table
        lookup_prefix: Prefix to add to lookup column names
        broadcast_lookup: If True, broadcast the lookup table for better performance
        default_values: Default values for lookup columns when no match found
        
    Returns:
        DataFrame with lookup columns added
    """
    # Build join condition
    join_conditions = [
        df[src_col] == lookup_df[lkp_col]
        for src_col, lkp_col in lookup_keys.items()
    ]
    join_condition = join_conditions[0]
    for cond in join_conditions[1:]:
        join_condition = join_condition & cond
    
    # Select only needed columns from lookup
    lookup_select = list(lookup_keys.values()) + lookup_columns
    lookup_subset = lookup_df.select(*lookup_select)
    
    # Rename lookup columns to avoid conflicts
    for col in lookup_columns:
        new_name = f"{lookup_prefix}{col}" if lookup_prefix else col
        if new_name in df.columns:
            new_name = f"lkp_{new_name}"
        lookup_subset = lookup_subset.withColumnRenamed(col, new_name)
    
    # Broadcast if specified
    if broadcast_lookup:
        lookup_subset = F.broadcast(lookup_subset)
    
    # Perform left join
    result_df = df.join(lookup_subset, join_condition, "left")
    
    # Drop duplicate key columns from lookup
    for lkp_col in lookup_keys.values():
        if lkp_col in result_df.columns:
            result_df = result_df.drop(lookup_subset[lkp_col])
    
    # Apply default values if specified
    if default_values:
        for col_name, default_val in default_values.items():
            if col_name in result_df.columns:
                result_df = result_df.withColumn(
                    col_name,
                    F.coalesce(F.col(col_name), F.lit(default_val))
                )
    
    return result_df


def apply_aggregation(
    df: DataFrame,
    group_by_columns: List[str],
    aggregations: Dict[str, tuple],
    having_condition: Optional[Union[Column, str]] = None
) -> DataFrame:
    """
    Apply aggregation transformation (equivalent to Informatica Aggregator transformation).
    
    Args:
        df: Input DataFrame
        group_by_columns: Columns to group by
        aggregations: Dictionary mapping output column names to (input_column, agg_function) tuples
                     agg_function can be: 'sum', 'count', 'avg', 'min', 'max', 'first', 'last'
        having_condition: Optional HAVING clause condition
        
    Returns:
        Aggregated DataFrame
    """
    agg_funcs = {
        'sum': F.sum,
        'count': F.count,
        'avg': F.avg,
        'min': F.min,
        'max': F.max,
        'first': F.first,
        'last': F.last,
        'collect_list': F.collect_list,
        'collect_set': F.collect_set,
        'count_distinct': F.countDistinct
    }
    
    agg_exprs = []
    for output_col, (input_col, agg_func) in aggregations.items():
        if agg_func.lower() in agg_funcs:
            agg_exprs.append(agg_funcs[agg_func.lower()](input_col).alias(output_col))
        else:
            raise ValueError(f"Unknown aggregation function: {agg_func}")
    
    result_df = df.groupBy(*group_by_columns).agg(*agg_exprs)
    
    if having_condition:
        if isinstance(having_condition, str):
            result_df = result_df.filter(F.expr(having_condition))
        else:
            result_df = result_df.filter(having_condition)
    
    return result_df


def apply_router(
    df: DataFrame,
    routes: Dict[str, Union[Column, str]]
) -> Dict[str, DataFrame]:
    """
    Apply router transformation (equivalent to Informatica Router transformation).
    
    Args:
        df: Input DataFrame
        routes: Dictionary mapping route names to filter conditions
        
    Returns:
        Dictionary mapping route names to filtered DataFrames
    """
    result = {}
    
    for route_name, condition in routes.items():
        if isinstance(condition, str):
            result[route_name] = df.filter(F.expr(condition))
        else:
            result[route_name] = df.filter(condition)
    
    return result


def apply_sorter(
    df: DataFrame,
    sort_columns: List[tuple],
    distinct: bool = False
) -> DataFrame:
    """
    Apply sorter transformation (equivalent to Informatica Sorter transformation).
    
    Args:
        df: Input DataFrame
        sort_columns: List of (column_name, ascending) tuples
        distinct: If True, remove duplicates
        
    Returns:
        Sorted DataFrame
    """
    sort_exprs = []
    for col_name, ascending in sort_columns:
        if ascending:
            sort_exprs.append(F.col(col_name).asc())
        else:
            sort_exprs.append(F.col(col_name).desc())
    
    result_df = df.orderBy(*sort_exprs)
    
    if distinct:
        result_df = result_df.dropDuplicates()
    
    return result_df


def apply_normalizer(
    df: DataFrame,
    array_column: str,
    output_columns: List[str],
    keep_columns: Optional[List[str]] = None
) -> DataFrame:
    """
    Apply normalizer transformation (equivalent to Informatica Normalizer transformation).
    
    This explodes array/struct columns into multiple rows.
    
    Args:
        df: Input DataFrame
        array_column: Column containing array/struct to explode
        output_columns: Names for the exploded columns
        keep_columns: Columns to keep from original DataFrame
        
    Returns:
        Normalized DataFrame with exploded rows
    """
    if keep_columns is None:
        keep_columns = [c for c in df.columns if c != array_column]
    
    # Explode the array column
    result_df = df.select(
        *keep_columns,
        F.posexplode(F.col(array_column)).alias("_idx", "_element")
    )
    
    # If the exploded element is a struct, extract fields
    element_type = df.schema[array_column].dataType.elementType
    if hasattr(element_type, 'fields'):
        for i, field in enumerate(element_type.fields):
            col_name = output_columns[i] if i < len(output_columns) else field.name
            result_df = result_df.withColumn(col_name, F.col(f"_element.{field.name}"))
        result_df = result_df.drop("_element")
    else:
        # Simple array - just rename the element
        col_name = output_columns[0] if output_columns else "_element"
        result_df = result_df.withColumnRenamed("_element", col_name)
    
    return result_df


def apply_joiner(
    df1: DataFrame,
    df2: DataFrame,
    join_keys: Dict[str, str],
    join_type: str = "inner",
    df2_columns: Optional[List[str]] = None
) -> DataFrame:
    """
    Apply joiner transformation (equivalent to Informatica Joiner transformation).
    
    Args:
        df1: Master/Detail DataFrame
        df2: Detail/Master DataFrame
        join_keys: Dictionary mapping df1 columns to df2 columns
        join_type: Type of join ('inner', 'left', 'right', 'full', 'cross')
        df2_columns: Columns to include from df2 (None = all)
        
    Returns:
        Joined DataFrame
    """
    # Build join condition
    join_conditions = [
        df1[col1] == df2[col2]
        for col1, col2 in join_keys.items()
    ]
    join_condition = join_conditions[0]
    for cond in join_conditions[1:]:
        join_condition = join_condition & cond
    
    # Select columns from df2
    if df2_columns:
        df2_select = df2.select(*list(join_keys.values()), *df2_columns)
    else:
        df2_select = df2
    
    # Rename df2 columns to avoid conflicts
    for col in df2_select.columns:
        if col in df1.columns and col not in join_keys.values():
            df2_select = df2_select.withColumnRenamed(col, f"df2_{col}")
    
    # Perform join
    result_df = df1.join(df2_select, join_condition, join_type)
    
    # Drop duplicate key columns
    for col2 in join_keys.values():
        if col2 in result_df.columns:
            result_df = result_df.drop(df2_select[col2])
    
    return result_df


def apply_update_strategy(
    df: DataFrame,
    strategy_column: str,
    strategy_expr: Union[Column, str]
) -> DataFrame:
    """
    Apply update strategy transformation (equivalent to Informatica Update Strategy).
    
    Args:
        df: Input DataFrame
        strategy_column: Name for the strategy column
        strategy_expr: Expression that returns 0=INSERT, 1=UPDATE, 2=DELETE, 3=REJECT
        
    Returns:
        DataFrame with strategy column added
    """
    if isinstance(strategy_expr, str):
        return df.withColumn(strategy_column, F.expr(strategy_expr))
    return df.withColumn(strategy_column, strategy_expr)


def apply_sequence(
    df: DataFrame,
    sequence_column: str,
    start_value: int = 1,
    increment: int = 1,
    partition_by: Optional[List[str]] = None,
    order_by: Optional[List[str]] = None
) -> DataFrame:
    """
    Apply sequence generator (equivalent to Informatica Sequence Generator).
    
    Args:
        df: Input DataFrame
        sequence_column: Name for the sequence column
        start_value: Starting value for the sequence
        increment: Increment value
        partition_by: Columns to partition by (for windowed sequences)
        order_by: Columns to order by within partitions
        
    Returns:
        DataFrame with sequence column added
    """
    if partition_by:
        window = Window.partitionBy(*partition_by)
        if order_by:
            window = window.orderBy(*order_by)
        else:
            window = window.orderBy(F.lit(1))
        
        return df.withColumn(
            sequence_column,
            (F.row_number().over(window) - 1) * increment + start_value
        )
    else:
        # Use monotonically_increasing_id for global sequence
        return df.withColumn(
            sequence_column,
            F.monotonically_increasing_id() * increment + start_value
        )


def apply_rank(
    df: DataFrame,
    rank_column: str,
    partition_by: List[str],
    order_by: List[tuple],
    rank_type: str = "rank"
) -> DataFrame:
    """
    Apply rank transformation (equivalent to Informatica Rank transformation).
    
    Args:
        df: Input DataFrame
        rank_column: Name for the rank column
        partition_by: Columns to partition by
        order_by: List of (column_name, ascending) tuples
        rank_type: Type of rank ('rank', 'dense_rank', 'row_number', 'percent_rank')
        
    Returns:
        DataFrame with rank column added
    """
    # Build order by expression
    order_exprs = []
    for col_name, ascending in order_by:
        if ascending:
            order_exprs.append(F.col(col_name).asc())
        else:
            order_exprs.append(F.col(col_name).desc())
    
    window = Window.partitionBy(*partition_by).orderBy(*order_exprs)
    
    rank_funcs = {
        'rank': F.rank(),
        'dense_rank': F.dense_rank(),
        'row_number': F.row_number(),
        'percent_rank': F.percent_rank()
    }
    
    if rank_type.lower() not in rank_funcs:
        raise ValueError(f"Unknown rank type: {rank_type}")
    
    return df.withColumn(rank_column, rank_funcs[rank_type.lower()].over(window))


def replacestr(
    col: Column,
    search_string: str,
    replace_string: str,
    occurrence: int = 0
) -> Column:
    """
    Replicate Informatica REPLACESTR function.
    
    Args:
        col: Input column
        search_string: String to search for
        replace_string: Replacement string
        occurrence: 0 = replace all, n = replace nth occurrence
        
    Returns:
        Column with replacements applied
    """
    if occurrence == 0:
        return F.regexp_replace(col, search_string, replace_string)
    else:
        # For specific occurrence, need custom logic
        # This is a simplified version - full implementation would need UDF
        return F.regexp_replace(col, search_string, replace_string)


def iif(
    condition: Column,
    true_value: Any,
    false_value: Any
) -> Column:
    """
    Replicate Informatica IIF function.
    
    Args:
        condition: Boolean condition
        true_value: Value if condition is true
        false_value: Value if condition is false
        
    Returns:
        Column with conditional values
    """
    return F.when(condition, true_value).otherwise(false_value)


def decode(
    col: Column,
    mappings: Dict[Any, Any],
    default: Any = None
) -> Column:
    """
    Replicate Informatica DECODE function.
    
    Args:
        col: Input column
        mappings: Dictionary mapping input values to output values
        default: Default value if no match
        
    Returns:
        Column with decoded values
    """
    result = None
    for search_val, result_val in mappings.items():
        if result is None:
            result = F.when(col == search_val, result_val)
        else:
            result = result.when(col == search_val, result_val)
    
    if default is not None:
        result = result.otherwise(default)
    
    return result
