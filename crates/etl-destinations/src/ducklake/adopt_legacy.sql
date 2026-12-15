-- Only store mappings for synchronized tables are eligible. Resolve each to
-- exactly one live object using DuckDB's ASCII case folding and all three
-- identifier components. Lock the matched rows until ownership commits.
with mappings as (
    select * from unnest($1::text[], $2::bigint[], $3::text[])
        as m(name, relation, physical_key)
), targets as (
    select m.*, t.table_id
    from mappings m
    join @schema@.ducklake_table t
      on lower(t.table_name collate "C") = m.physical_key::jsonb->>2
     and t.end_snapshot is null
    join @schema@.ducklake_schema s
      on s.schema_id = t.schema_id and s.end_snapshot is null
     and lower(s.schema_name collate "C") = m.physical_key::jsonb->>1
    left join @schema@.ducklake_schema parent
      on parent.schema_id = (to_jsonb(s)->>'parent_schema_id')::bigint
     and parent.end_snapshot is null
    where lower(parent.schema_name collate "C") is not distinct from m.physical_key::jsonb->>0
      and to_jsonb(parent)->>'parent_schema_id' is null
      and (to_jsonb(s)->>'parent_schema_id' is null or parent.schema_id is not null)
    for share of t, s
), candidates as (
    select *, count(*) over (partition by name) as name_count,
              count(*) over (partition by physical_key) as key_count
    from targets
)
insert into @schema@.__etl_replay_epochs as e
    (table_name, replay_epoch, owner_pipeline, source_generation, claim_generation,
     source_relation, physical_key, object_id)
select c.name, $6, $4, $5, $5, c.relation, c.physical_key, c.table_id
from candidates c
where c.name_count = 1 and c.key_count = 1
  and not exists (
      select from @schema@.__etl_replay_epochs old
      where old.physical_key = c.physical_key or old.object_id = c.table_id
  )
-- A missing epoch row predates epoch tracking. Preserve every existing epoch
-- and never take an in-progress copy or an already claimed object.
on conflict (table_name) do update set
    owner_pipeline = excluded.owner_pipeline,
    source_generation = excluded.source_generation,
    claim_generation = excluded.claim_generation,
    source_relation = excluded.source_relation,
    physical_key = excluded.physical_key,
    object_id = excluded.object_id
where e.pending_replay_epoch is null and e.owner_pipeline is null
  and e.source_generation is null and e.claim_generation is null
  and e.source_relation is null and e.object_id is null and e.physical_key is null
