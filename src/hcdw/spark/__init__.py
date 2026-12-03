"""Engine `spark`: builds the staging contract through a Parquet data lake with PySpark.

source files -> bronze (as delivered, text) -> silver (typed, checked; bad rows to quarantine)
             -> gold (the aggregate tables) -> DuckDB staging contract (see hcdw.contract).
"""
