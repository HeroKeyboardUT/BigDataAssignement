-- One row: how this warehouse was built. Written by hcdw/etl/pipeline.py at the end of every build, so
-- every warehouse says which engine, mode and data rules made it, whichever engine that was.
CREATE OR REPLACE TABLE meta.build_info (
    engine         VARCHAR   NOT NULL CHECK (engine IN ('duckdb', 'spark')),
    mode           VARCHAR   NOT NULL CHECK (mode IN ('backfill', 'incremental')),
    rules          VARCHAR   NOT NULL CHECK (rules IN ('v1', 'v2')),          -- pipeline.rules in effect
    storage        VARCHAR   NOT NULL CHECK (storage IN ('warehouse', 'lake')),  -- where staging was built
    contract_hash  VARCHAR   NOT NULL,   -- hcdw.ops.contract_hash: SQL files, sources catalog, data rules
    batches        VARCHAR[] NOT NULL,   -- landing batches the warehouse holds, in arrival order
    built_at       TIMESTAMP NOT NULL
);
