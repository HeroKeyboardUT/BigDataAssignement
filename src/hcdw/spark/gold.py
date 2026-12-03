"""Gold layer of the spark engine: the aggregate queries of src/sql/transform/1*.sql in Spark SQL
(see hcdw.etl.aggregate.aggregate_queries, the one translator of those files)."""
from __future__ import annotations

from hcdw.etl.aggregate import aggregate_queries


def queries() -> list[tuple[str, str]]:
    """(table, Spark SQL query) of every aggregate table, in build order."""
    return aggregate_queries("spark")
