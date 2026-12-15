-- Direct catalog sessions carry a private per-destination writer ID. Keep
-- retired IDs so a delayed native transaction cannot be mistaken for setup.
create table if not exists @schema@.__etl_replay_writers (
    writer text primary key,
    backend integer not null,
    retired boolean not null default false
);

create table if not exists @schema@.__etl_replay_sources (
    namespace text not null,
    pipeline_id text not null,
    branch text not null,
    server_start text,
    through_lsn pg_lsn not null,
    generation text not null,
    writer text,
    primary key (namespace, pipeline_id)
);

-- Catalogs created by the earlier preview have no server or writer identity.
alter table @schema@.__etl_replay_sources
    add column if not exists server_start text,
    add column if not exists writer text;

create or replace function @schema@.__etl_guard_writer() returns trigger
language plpgsql set search_path = pg_catalog, @schema@, pg_temp as $guard$
declare
    registration __etl_replay_writers%rowtype;
begin
    -- FOR SHARE serializes the whole catalog transaction with retirement.
    -- Under repeatable read a concurrent retirement aborts the old snapshot.
    select * into registration from __etl_replay_writers
        where writer = current_setting('etl.writer', true) for share;
    if found then
        if registration.retired then
            raise exception 'DuckLake replay writer has been replaced';
        end if;
        if not exists (select from pg_stat_get_activity(registration.backend)) then
            raise exception 'DuckLake replay writer lost its catalog session' using errcode = '08006';
        end if;
    end if;
    return new;
end
$guard$;

-- Every DuckLake mutation publishes a snapshot. Direct replay-epoch changes
-- run through the same gate, including completion of a previously started copy.
create or replace trigger __etl_guard_snapshot before insert on @schema@.ducklake_snapshot
    for each row when (current_setting('etl.writer', true) is not null)
    execute function @schema@.__etl_guard_writer();
create or replace trigger __etl_guard_epoch before insert or update on @schema@.__etl_replay_epochs
    for each row when (current_setting('etl.writer', true) is not null)
    execute function @schema@.__etl_guard_writer();

-- Record the catalog object ID in the very transaction that creates the
-- table. A crash before the first copy batch must still leave a provable owner.
create or replace function @schema@.__etl_track_object() returns trigger
language plpgsql set search_path = pg_catalog, @schema@, pg_temp as $track$
declare
    target_key jsonb;
    expected bigint;
begin
    select jsonb_build_array(lower(parent.schema_name collate "C"),
                             lower(s.schema_name collate "C"), lower(new.table_name collate "C"))
    into target_key
    from ducklake_schema s left join ducklake_schema parent
      on parent.schema_id = (to_jsonb(s)->>'parent_schema_id')::bigint and parent.end_snapshot is null
    where s.schema_id = new.schema_id and s.end_snapshot is null
      and to_jsonb(parent)->>'parent_schema_id' is null;

    if tg_op = 'INSERT' then
        update __etl_replay_epochs e set object_id = new.table_id
        from __etl_replay_sources r
        where r.writer = current_setting('etl.writer', true)
          and e.owner_pipeline = r.pipeline_id and e.claim_generation = r.generation
          and e.physical_key::jsonb = target_key and e.source_generation is null
          and e.object_id is null;
    elsif new.end_snapshot is not null then
        -- A concurrent external replacement between claim and DROP must roll
        -- back the entire DuckLake transaction, including the physical drop.
        select e.object_id into expected from __etl_replay_epochs e
        join __etl_replay_sources r on r.pipeline_id = e.owner_pipeline
        where r.writer = current_setting('etl.writer', true)
          and e.claim_generation = r.generation and e.physical_key::jsonb = target_key
          and e.pending_replay_epoch is not null and e.source_generation is null;
        if found then
            if expected is distinct from old.table_id then
                raise exception 'DuckLake copy target was replaced';
            end if;
            update __etl_replay_epochs set object_id = null
            where object_id = old.table_id and physical_key::jsonb = target_key;
        end if;
    end if;
    return new;
end
$track$;

create or replace trigger __etl_track_object after insert or update of end_snapshot on @schema@.ducklake_table
    for each row when (current_setting('etl.writer', true) is not null)
    execute function @schema@.__etl_track_object();
