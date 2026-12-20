-- Restore the 20261120120000 trigger function, which emits full column lists
-- without written markers, then remove the removed-default trigger and the
-- written-column helper. Already emitted messages remain self-contained in WAL.

drop event trigger if exists supabase_etl_ddl_removed_default_trigger;
drop function if exists etl.record_removed_defaults();

-- Replace the function in place so the event trigger keeps its owner and
-- enabled state.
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
                'publication_column_attnums', r.publication_column_attnums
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
                    pc.publication_column_attnums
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
                            'default_expression', s.default_expression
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
                    from etl.describe_table_columns(c.oid) s
                    where pc.publication_column_attnums is not null
                ) ss
                where c.relkind in ('r', 'p') and c.relpersistence = 'p'
                  and pc.publication_column_attnums is not null
        ) r;
    exception when others then
        raise warning 'supabase_etl schema change capture failed: %', sqlerrm
            using detail = pg_catalog.format('SQLSTATE %s.', sqlstate),
                  hint = 'Affected ETL tables may need resynchronization.';
        return;
    end;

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

Schema, identity, and publication filters share one statement snapshot through
stable helpers. Payloads omit submitted SQL and command descriptions. Messages
roll back with DDL and retain statement order. Capture does not synchronize rows
for membership or partition-topology changes.

Runs as its owner, the role that installed ETL, so DDL issuers need no helper
grants. Capture failures raise a warning instead of aborting the DDL. Disable
capture with ALTER EVENT TRIGGER supabase_etl_ddl_message_trigger DISABLE as
that owner or a superuser.$$;

drop function etl.describe_written_table_columns(pg_catalog.oid);
