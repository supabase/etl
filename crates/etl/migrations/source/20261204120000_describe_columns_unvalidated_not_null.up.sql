-- Report a column as not null only when its not-null constraint is validated.
--
-- Copy and CDC read nullability from `etl.describe_table_columns`, which
-- returned `pg_attribute.attnotnull` alone. PostgreSQL 18 sets that flag for
-- `alter table ... add constraint ... not null c not valid` without scanning
-- the table, so rows written earlier keep their nulls until
-- `validate constraint` runs. Updating or deleting one of those rows under
-- `replica identity full` sends an old row with a null that the decoder
-- rejects, which stops the apply worker on every retry.
--
-- Only the `attnotnull` expression changes. The signature, settings, owner,
-- grants and comment are kept.

create or replace function etl.describe_table_columns(p_table pg_catalog.oid)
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
    missing_value_expression pg_catalog.text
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
        -- PostgreSQL 18 sets attnotnull for a `not null ... not valid`
        -- constraint without checking existing rows, so they can still
        -- hold nulls. Earlier versions have no not-null constraint rows.
        a.attnotnull and not exists (
            select 1
            from pg_catalog.pg_constraint con
            where con.conrelid = a.attrelid
              and con.contype = 'n'
              and con.conkey = array[a.attnum]
              and not con.convalidated
        ) as attnotnull,
        -- Defaults contain no column references; generated expressions are
        -- excluded below. OID 0 avoids opening and locking each table.
        case when a.atthasdef then pg_catalog.pg_get_expr(ad.adbin, 0) end as default_expression,
        a.atthasmissing,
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
    where a.attrelid = p_table and a.attnum > 0
      and not a.attisdropped and a.attgenerated = ''
-- Keep this CTE materialized so the planner cannot inline array_to_json past
-- the missing_value_supported guard or evaluate it more than once per column.
), converted_values as materialized (
    select v.attname, v.attnum, v.atttypid, v.atttypmod, v.attnotnull,
           v.default_expression, v.atthasmissing, v.missing_value_supported,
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
select l.attname, l.attnum, l.atttypid, l.atttypmod,
       pg_catalog.format_type(l.atttypid, l.atttypmod)::pg_catalog.text,
       b.base_type_oid, b.base_typmod, b.base_formatted_type,
       l.attnotnull, l.default_expression,
       case when l.missing_literal is distinct from l.default_expression
            then l.missing_literal end
from literals l
cross join lateral etl.describe_base_type(l.atttypid, l.atttypmod) b
order by l.attnum;
$fnc$;
