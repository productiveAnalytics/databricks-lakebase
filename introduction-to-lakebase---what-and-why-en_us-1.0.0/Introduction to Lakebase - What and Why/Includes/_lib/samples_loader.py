"""
Samples-catalog loader.

Reads from the Databricks `samples` catalog, optionally applies a named
transform from `_lib/transforms/`, writes to a target Delta table (and
optionally enables Change Data Feed).

Used by setup_orchestrator when config.data.source == 'samples'. Marketplace
Delta Shares are no longer used by the Lakebase curriculum; the policy is
samples-first, then layer additional tables only when the topic needs a
shape samples cannot provide.
"""
from pyspark.sql import SparkSession

from .transforms import get_transform

spark = SparkSession.builder.getOrCreate()


def load_samples_data(
    samples_table: str,
    target_table: str,
    row_count: int = None,
    transform_name: str = None,
    enable_cdf: bool = False,
) -> dict:
    """Load data from a Databricks samples table into a course target table.

    Parameters
    ----------
    samples_table : str
        Source table, fully qualified (e.g. 'samples.tpch.orders').
    target_table : str
        Destination table, fully qualified (e.g. 'labuser_jade.intro_lakebase.orders').
    row_count : int, optional
        If set, limit to this many rows. Applied after the transform.
    transform_name : str, optional
        Name of a transform registered in `_lib/transforms/`. The transform
        receives (samples_table, row_count) and returns a Spark DataFrame.
        If omitted, the samples table is read verbatim and limited.
    enable_cdf : bool
        If True, sets `delta.enableChangeDataFeed=true` on the target table.

    Returns
    -------
    dict
        {'target_table': str, 'rows_loaded': int}
    """
    if transform_name:
        transform_fn = get_transform(transform_name)
        df = transform_fn(samples_table, row_count)
    else:
        df = spark.table(samples_table)
        if row_count:
            df = df.limit(row_count)

    writer = df.write.mode("overwrite").format("delta").option("overwriteSchema", "true")
    if enable_cdf:
        writer = writer.option("delta.enableChangeDataFeed", "true")
    writer.saveAsTable(target_table)

    actual = spark.table(target_table).count()
    target_short = target_table.split(".")[-1]
    suffix = f" (transform={transform_name})" if transform_name else ""
    cdf_note = ", CDF on" if enable_cdf else ""
    pass  # silenced: print(f"  Data:    {actual:,} rows -> {target_short}{suffix}{cdf_note}")
    return {"target_table": target_table, "rows_loaded": actual}
