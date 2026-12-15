-- Optional, one-time upgrade. Run in the DuckLake metadata schema with
-- the old writer stopped. See DEVELOPMENT.md before supplying any rows.
-- ETL never creates this table or infers approvals from live table names.
create table __etl_legacy_adoptions (
    namespace text not null,
    pipeline_id text not null,
    branch text not null,
    server_start text not null,
    checkpoint pg_lsn not null,
    source_relation bigint not null,
    table_name text not null,
    object_id bigint not null unique,
    replay_epoch text not null,
    primary key (namespace, pipeline_id, source_relation),
    unique (namespace, pipeline_id, table_name)
);
