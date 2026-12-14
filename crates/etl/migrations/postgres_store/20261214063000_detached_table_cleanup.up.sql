-- Retain the requested generation across a writer restart and an uncertain response.
create table etl.detached_table_cleanup (
    pipeline_id_v2 text not null,
    operation_id uuid not null,
    table_id oid not null,
    source_schema text not null,
    source_table text not null,
    schema_selection boolean not null,
    destination_table_id text not null,
    destination_table_uuid uuid,
    requested_at timestamptz not null default now(),
    completed_at timestamptz,
    superseded boolean not null default false,
    primary key (pipeline_id_v2, operation_id, table_id)
);
create unique index detached_table_cleanup_pending
    on etl.detached_table_cleanup (pipeline_id_v2, table_id)
    where completed_at is null;
