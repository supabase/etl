-- Capture schema changes as the column versions each transaction wrote.
--
-- The trigger reads catalogs through the DDL transaction's snapshot. Under
-- REPEATABLE READ or SERIALIZABLE, that snapshot can predate another
-- transaction's committed DDL, so a full column list can omit or revert
-- changes ETL already applied. Messages now mark the catalog rows the
-- transaction wrote itself. ETL applies those rows over its stored schema and
-- ignores the rest, which keeps earlier transactions' changes.
--
-- A stale snapshot cannot see a default that another transaction added and
-- this one removed, so a sql_drop trigger records removed defaults for the
-- statement's message. Existing helpers are unchanged for copy and older
-- binaries.

create function etl.describe_written_table_columns(p_table pg_catalog.oid)
returns table (
    attname pg_catalog.text,
    attnum pg_catalog.int4,
    atttypid pg_catalog.oid,
    atttypmod pg_catalog.int4,
    formatted_type pg_catalog.text,
    base_type_oid pg_catalog.oid,
    base_typmod pg_catalog.int4,
    base_formatted_type pg_catalog.text,
    attnotnull pg_catalog.bool,
    default_expression pg_catalog.text,
    missing_value_expression pg_catalog.text,
    written pg_catalog.bool,
    default_written pg_catalog.bool,
    has_default pg_catalog.bool
)
language sql
stable
strict
set search_path = pg_catalog
-- Render defaults and missing values identically in every caller's session,
-- using the formats of ETL's own connections.
set datestyle = 'ISO, MDY'
set intervalstyle = 'postgres'
set extra_float_digits = 3
set timezone = 'UTC'
set bytea_output = 'hex'
set standard_conforming_strings = on
set quote_all_identifiers = off
as
$fnc$
with column_values as (
    select
        a.attname::pg_catalog.text,
        a.attnum::pg_catalog.int4,
        a.atttypid,
        a.atttypmod,
        a.attnotnull,
        -- Defaults contain no column references; generated expressions are
        -- excluded below. OID 0 avoids opening and locking each table.
        case when a.atthasdef then pg_catalog.pg_get_expr(ad.adbin, 0) end as default_expression,
        a.atthasmissing,
        a.atthasdef,
        -- A visible catalog row no older than this transaction's ID was
        -- written by this transaction, one of its subtransactions, or a
        -- transaction that committed before this READ COMMITTED statement.
        -- Each describes the current definition. Rows written by
        -- transactions that committed after an older snapshot are
        -- invisible, so a stale row is never marked written. The ID is
        -- read without assigning one: the DDL that fired the trigger
        -- already wrote catalog rows.
        coalesce(pg_catalog.age(a.xmin) <= tx.own_age, false) as written,
        coalesce(ad.oid is not null and pg_catalog.age(ad.xmin) <= tx.own_age, false)
            as default_written,
        -- Partitioned tables store no rows or missing values; partitions keep
        -- the add-time values, so fall back to the current default.
        c.relkind <> 'p' and a.atttypid in (
            'pg_catalog.bool'::pg_catalog.regtype,
            'pg_catalog.int2'::pg_catalog.regtype, 'pg_catalog.int4'::pg_catalog.regtype,
            'pg_catalog.int8'::pg_catalog.regtype, 'pg_catalog.oid'::pg_catalog.regtype,
            'pg_catalog.float4'::pg_catalog.regtype,
            'pg_catalog.float8'::pg_catalog.regtype, 'pg_catalog.numeric'::pg_catalog.regtype,
            'pg_catalog.text'::pg_catalog.regtype, 'pg_catalog.varchar'::pg_catalog.regtype,
            'pg_catalog.bpchar'::pg_catalog.regtype, 'pg_catalog.name'::pg_catalog.regtype,
            'pg_catalog.char'::pg_catalog.regtype, 'pg_catalog.uuid'::pg_catalog.regtype,
            'pg_catalog.date'::pg_catalog.regtype, 'pg_catalog.time'::pg_catalog.regtype,
            'pg_catalog.timetz'::pg_catalog.regtype, 'pg_catalog.timestamp'::pg_catalog.regtype,
            'pg_catalog.timestamptz'::pg_catalog.regtype, 'pg_catalog.interval'::pg_catalog.regtype,
            'pg_catalog.json'::pg_catalog.regtype, 'pg_catalog.jsonb'::pg_catalog.regtype
        ) as missing_value_supported,
        a.attmissingval
    from pg_catalog.pg_attribute a
    join pg_catalog.pg_class c
      on c.oid = a.attrelid
    left join pg_catalog.pg_attrdef ad
      on ad.adrelid = a.attrelid and ad.adnum = a.attnum
    cross join (
        select pg_catalog.age(pg_catalog.xid(pg_catalog.pg_current_xact_id_if_assigned())) as own_age
    ) tx
    where a.attrelid = p_table and a.attnum > 0
      and not a.attisdropped and a.attgenerated = ''
-- Keep this CTE materialized so the planner cannot inline array_to_json past
-- the missing_value_supported guard or evaluate it more than once per column.
), converted_values as materialized (
    select v.attname, v.attnum, v.atttypid, v.atttypmod, v.attnotnull,
           v.default_expression, v.atthasmissing, v.missing_value_supported,
           v.atthasdef, v.written, v.default_written,
           -- Generic JSON conversion can invoke untrusted casts. Do not run
           -- those with the SECURITY DEFINER trigger owner's privileges.
           case when v.missing_value_supported and v.atthasmissing
                then pg_catalog.array_to_json(v.attmissingval)->0 end as missing_value
    from column_values v
), literals as (
    select v.*,
        -- Quote like pg_get_expr: standard-conforming strings, never E''.
        case
            when not v.missing_value_supported then null
            -- No stored missing value is ambiguous: the column may have been
            -- added without a default, or a heap rewrite may have materialized
            -- its add-time value into every row and cleared the flag. Report
            -- no hint so destinations keep the current-default fallback.
            when not v.atthasmissing then null
            when v.atttypid in ('pg_catalog.json'::pg_catalog.regtype, 'pg_catalog.jsonb'::pg_catalog.regtype)
                then '''' || pg_catalog.replace(v.missing_value::pg_catalog.text, '''', '''''') || ''''
            -- A bare numeric -0 becomes positive zero before a float cast.
            when v.atttypid in ('pg_catalog.float4'::pg_catalog.regtype, 'pg_catalog.float8'::pg_catalog.regtype)
                then '''' || (v.missing_value #>> '{}') || ''''
            when pg_catalog.json_typeof(v.missing_value) in ('number', 'boolean')
                then v.missing_value::pg_catalog.text
            when pg_catalog.json_typeof(v.missing_value) = 'string'
                then '''' || pg_catalog.replace(v.missing_value #>> '{}', '''', '''''') || ''''
            -- Array/composite defaults retain the existing portability fallback.
        end as missing_literal
    from converted_values v
)
-- An older snapshot can still see a row version this transaction replaced,
-- next to its own version. Keep one row per column, preferring the
-- versions this transaction wrote.
select distinct on (l.attnum)
       l.attname, l.attnum, l.atttypid, l.atttypmod,
       pg_catalog.format_type(l.atttypid, l.atttypmod)::pg_catalog.text,
       b.base_type_oid, b.base_typmod, b.base_formatted_type,
       l.attnotnull, l.default_expression,
       case when l.missing_literal is distinct from l.default_expression
            then l.missing_literal end,
       l.written, l.default_written, l.atthasdef
from literals l
cross join lateral etl.describe_base_type(l.atttypid, l.atttypmod) b
order by l.attnum, l.written desc, l.default_written desc;
$fnc$;


revoke all on function etl.describe_written_table_columns(pg_catalog.oid) from public;

comment on function etl.describe_written_table_columns(pg_catalog.oid) is
$$Returns etl.describe_table_columns output with one row per column and
markers for the catalog rows the calling transaction wrote: written for the
pg_attribute row (name, type, nullability, missing value and has_default) and
default_written for the pg_attrdef row (default_expression). Unmarked fields
may come from a stale snapshot.$$;

-- Records defaults removed by the current ALTER TABLE statement. The
-- ddl_command_end trigger reads and clears the transaction-local setting, so
-- each message carries only its own statement's removals.
create function etl.record_removed_defaults()
returns pg_catalog.event_trigger
language plpgsql
security definer
set search_path = pg_catalog
as
$fnc$
begin
    if pg_catalog.lower(pg_catalog.btrim(
           pg_catalog.current_setting('supabase_etl.skip_ddl_log', true), E' \t\n\r\f\v'
       )) in ('t', 'tr', 'tru', 'true', 'y', 'ye', 'yes', 'on', '1') then
        return;
    end if;

    if pg_catalog.current_setting('wal_level', true) is distinct from 'logical' then
        return;
    end if;

    -- Never block customer DDL. Like the message trigger, this only reads
    -- catalogs, so its subtransaction never takes an XID.
    begin
        perform pg_catalog.set_config(
            'supabase_etl.removed_defaults',
            (coalesce(
                nullif(pg_catalog.current_setting('supabase_etl.removed_defaults', true), '')::pg_catalog.jsonb,
                '[]'::pg_catalog.jsonb
            ) || coalesce((
                -- Names resolve through the relation cache, so they are current
                -- even when the transaction snapshot is stale.
                select pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                    'oid', t.table_oid::pg_catalog.int8,
                    'attname', d.address_names[3]
                ))
                from pg_catalog.pg_event_trigger_dropped_objects() d
                cross join lateral (
                    select pg_catalog.to_regclass(
                        pg_catalog.quote_ident(d.address_names[1]) || '.'
                        || pg_catalog.quote_ident(d.address_names[2])
                    )::pg_catalog.oid as table_oid
                ) t
                where d.object_type = 'default value' and t.table_oid is not null
            ), '[]'::pg_catalog.jsonb))::pg_catalog.text,
            true
        );
    exception when others then
        raise warning 'supabase_etl removed default capture failed: %', sqlerrm
            using detail = pg_catalog.format('SQLSTATE %s.', sqlstate),
                  hint = 'Affected ETL tables may need resynchronization.';
    end;
end;
$fnc$;

revoke all on function etl.record_removed_defaults() from public;

comment on function etl.record_removed_defaults() is
$$Records defaults removed by the current ALTER TABLE statement in the
transaction-local supabase_etl.removed_defaults setting, keyed by table OID and
current column name. etl.emit_schema_change_messages reads and clears it.$$;

create event trigger supabase_etl_ddl_removed_default_trigger
    on sql_drop
    when tag in ('ALTER TABLE')
    execute function etl.record_removed_defaults();

create or replace function etl.emit_schema_change_messages()
returns pg_catalog.event_trigger
language plpgsql
security definer
set search_path = pg_catalog
as
$fnc$
declare
    v_messages pg_catalog.jsonb[];
    v_msg_json pg_catalog.jsonb;
begin
    -- A reset placeholder reads as an empty string. Never cast the value: an
    -- invalid setting must not make customer DDL fail. The list mirrors the
    -- true spellings PostgreSQL's boolean input accepts, including prefixes,
    -- so values that opted out before this upgrade still do.
    if pg_catalog.lower(pg_catalog.btrim(
           pg_catalog.current_setting('supabase_etl.skip_ddl_log', true), E' \t\n\r\f\v'
       )) in ('t', 'tr', 'tru', 'true', 'y', 'ye', 'yes', 'on', '1') then
        return;
    end if;

    -- Without logical WAL there is no downstream consumer for emitted messages.
    if pg_catalog.current_setting('wal_level', true) is distinct from 'logical' then
        return;
    end if;

    -- Never block customer DDL. Capture only reads catalogs inside this
    -- exception block, so its subtransaction never takes an XID; emitting here
    -- would give the messages a subtransaction XID and change how decoding
    -- orders them against DML in the same transaction. On failure, the DDL
    -- commits without a snapshot; ETL only detects the gap when a later real
    -- relation disagrees with its stored schema.
    begin
        -- All payload fields use this one statement's catalog snapshot.
        select coalesce(pg_catalog.array_agg(
            pg_catalog.jsonb_build_object(
                'command_tag', tg_tag,
                'nspname', r.nspname,
                'relname', r.relname,
                'oid', r.table_oid::pg_catalog.int8,
                'identity', r.identity,
                'columns', r.columns,
                'publication_column_attnums', r.publication_column_attnums,
                'dropped_attnums', r.dropped_attnums,
                'removed_default_columns', r.removed_default_columns
            ) || case when r.publication_name is null then '{}'::pg_catalog.jsonb
                      else pg_catalog.jsonb_build_object('publication_name', r.publication_name)
                 end
            order by r.table_oid
        ), '{}') into v_messages
        from (
                with recursive event_commands as (
                    select
                        d.classid,
                        d.objid,
                        d.object_type
                    from pg_catalog.pg_event_trigger_ddl_commands() d
                    where d.objid is not null
                      and not coalesce(d.in_extension, false)
                ),
                base as (
                    -- Table DDL is unscoped. Per-table publication commands identify a
                    -- surviving pg_publication_rel row with both target and publication.
                    select
                        coalesce(pr.prrelid, d.objid) as table_oid,
                        p.pubname as publication_name
                    from event_commands d
                    left join pg_catalog.pg_publication_rel pr
                      on d.classid = 'pg_catalog.pg_publication_rel'::pg_catalog.regclass
                     and d.objid = pr.oid
                    left join pg_catalog.pg_publication p
                      on p.oid = pr.prpubid
                    where (
                          d.object_type in ('table', 'table column')
                          or pr.prrelid is not null
                      )
                    union all
                    -- Publication-level commands identify pg_publication. Expand its
                    -- post-command members without parsing submitted SQL.
                    select
                        c.oid as table_oid,
                        p.pubname as publication_name
                    from event_commands d
                    join pg_catalog.pg_publication p
                      on d.classid = 'pg_catalog.pg_publication'::pg_catalog.regclass
                     and d.objid = p.oid
                    cross join lateral etl.publication_table_candidates(p.oid) candidate
                    join pg_catalog.pg_class c on c.oid = candidate.table_oid
                ),
                -- Table DDL also refreshes descendants, which recursive commands
                -- change without separate pg_event_trigger_ddl_commands() rows.
                -- Ancestors and siblings keep their descriptions: PostgreSQL rejects
                -- adding, dropping, renaming, or retyping a partition's columns.
                -- UNION emits each identity once, including across inheritance diamonds.
                -- Publication DDL already supplies its scoped effective identities.
                affected as (
                    select b.* from base b
                    union
                    select
                        i.inhrelid,
                        b.publication_name
                    from affected b
                    join pg_catalog.pg_inherits i on i.inhparent = b.table_oid
                    where b.publication_name is null and not i.inhdetachpending
                )
                select
                    c.oid as table_oid,
                    n.nspname,
                    c.relname,
                    ddl.publication_name,
                    ss.columns,
                    etl.describe_table_identity(c.oid) as identity,
                    pc.publication_column_attnums,
                    dr.dropped_attnums,
                    rd.removed_default_columns
                from affected ddl
                join pg_catalog.pg_class c
                  on c.oid = ddl.table_oid
                join pg_catalog.pg_namespace n
                  on n.oid = c.relnamespace
                cross join lateral (
                    select pg_catalog.jsonb_object_agg(
                        p.publication_name, pg_catalog.to_jsonb(p.column_attnums)
                    ) as publication_column_attnums
                    from etl.describe_table_publication_columns(c.oid, ddl.publication_name::pg_catalog.text) p
                ) pc
                cross join lateral (
                    select coalesce(pg_catalog.jsonb_agg(
                        pg_catalog.jsonb_build_object(
                            'attname', s.attname,
                            'attnum', s.attnum,
                            'atttypid', s.atttypid::pg_catalog.int8,
                            'atttypmod', s.atttypmod,
                            'formatted_type', s.formatted_type,
                            'attnotnull', s.attnotnull,
                            'default_expression', s.default_expression,
                            'written', s.written,
                            'default_written', s.default_written,
                            'has_default', s.has_default
                        )
                        -- Only domains carry a base type; ETL treats a missing
                        -- base as the column's own type.
                        || case when s.base_type_oid = s.atttypid then '{}'::pg_catalog.jsonb
                                else pg_catalog.jsonb_build_object(
                                    'base_type_oid', s.base_type_oid::pg_catalog.int8,
                                    'base_typmod', s.base_typmod,
                                    'base_formatted_type', s.base_formatted_type
                                )
                           end
                        || case when s.missing_value_expression is null then '{}'::pg_catalog.jsonb
                                  else pg_catalog.jsonb_build_object('missing_value_expression', s.missing_value_expression)
                             end order by s.attnum
                    ), '[]'::pg_catalog.jsonb) as columns
                    from etl.describe_written_table_columns(c.oid) s
                    where pc.publication_column_attnums is not null
                ) ss
                -- Columns this transaction dropped. A stale snapshot can still
                -- show their previous live version.
                cross join lateral (
                    select coalesce(pg_catalog.jsonb_agg(a.attnum::pg_catalog.int4 order by a.attnum),
                                    '[]'::pg_catalog.jsonb) as dropped_attnums
                    from pg_catalog.pg_attribute a
                    where a.attrelid = c.oid and a.attnum > 0 and a.attisdropped
                      and pg_catalog.age(a.xmin) <= pg_catalog.age(
                          pg_catalog.xid(pg_catalog.pg_current_xact_id_if_assigned()))
                ) dr
                -- Defaults this statement removed, recorded by the sql_drop
                -- trigger by their current column names. A stale snapshot cannot
                -- see a default another transaction added and this one removed.
                cross join lateral (
                    select coalesce(pg_catalog.jsonb_agg(x.value->>'attname'),
                                    '[]'::pg_catalog.jsonb) as removed_default_columns
                    from pg_catalog.jsonb_array_elements(coalesce(
                        nullif(pg_catalog.current_setting('supabase_etl.removed_defaults', true), '')::pg_catalog.jsonb,
                        '[]'::pg_catalog.jsonb)) x
                    where (x.value->>'oid')::pg_catalog.int8 = c.oid::pg_catalog.int8
                ) rd
                where c.relkind in ('r', 'p') and c.relpersistence = 'p'
                  and pc.publication_column_attnums is not null
        ) r;
    exception when others then
        raise warning 'supabase_etl schema change capture failed: %', sqlerrm
            using detail = pg_catalog.format('SQLSTATE %s.', sqlstate),
                  hint = 'Affected ETL tables may need resynchronization.';
        return;
    end;

    -- Removed defaults belong to this statement only.
    perform pg_catalog.set_config('supabase_etl.removed_defaults', '', true);

    foreach v_msg_json in array v_messages loop
        perform pg_catalog.pg_logical_emit_message(
            true,
            'supabase_etl_ddl',
            pg_catalog.convert_to(v_msg_json::pg_catalog.text, 'utf8')
        );
    end loop;
end;
$fnc$;


revoke all on function etl.emit_schema_change_messages() from public;

comment on function etl.emit_schema_change_messages() is
$$Emits transactional schema snapshots for effective published permanent tables.
Table DDL refreshes the altered table and its inheritance descendants, each
using its own schema.
Publication DDL describes surviving targets scoped to the changed publication.
Removed membership rows and other catalog object types emit no snapshots.

Each column marks whether this transaction wrote its catalog rows. Messages
also list columns this transaction dropped and defaults the statement removed.
ETL applies only written fields over its stored schema, because unmarked
fields may come from a stale transaction snapshot.

Schema, identity, and publication filters share one statement snapshot through
stable helpers. Payloads omit submitted SQL and command descriptions. Messages
roll back with DDL and retain statement order. Capture does not synchronize rows
for membership or partition-topology changes.

Runs as its owner, the role that installed ETL, so DDL issuers need no helper
grants. Capture failures raise a warning instead of aborting the DDL. Disable
capture with ALTER EVENT TRIGGER supabase_etl_ddl_message_trigger DISABLE as
that owner or a superuser.$$;

-- CREATE OR REPLACE keeps the trigger function's original owner, while the new
-- helper belongs to the role running this upgrade. Let the owner execute it so
-- the SECURITY DEFINER trigger does not fail open.
do $do$
declare
    v_owner pg_catalog.regrole;
begin
    select p.proowner::pg_catalog.regrole into v_owner
    from pg_catalog.pg_proc p
    where p.oid = 'etl.emit_schema_change_messages()'::pg_catalog.regprocedure;

    execute pg_catalog.format(
        'grant execute on function etl.describe_written_table_columns(pg_catalog.oid) to %s',
        v_owner
    );
end
$do$;
