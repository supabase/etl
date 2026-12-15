-- Only an operator who verified the old source and physical tables can
-- supply this record. Consume the entire set or roll the transaction back.
with approved as (
    delete from @schema@.__etl_legacy_adoptions
    where namespace = $1 and pipeline_id = $2
    returning *
), adopted as (
    insert into @schema@.__etl_replay_epochs as e
        (table_name, replay_epoch, owner_pipeline, source_generation, claim_generation,
         source_relation, physical_key, object_id)
    select a.table_name, a.replay_epoch, $2, $6, $6, a.source_relation, m.physical_key, a.object_id
    from approved a
    join unnest($7::text[], $8::bigint[], $9::text[]) as m(table_name, source_relation, physical_key)
        using (table_name, source_relation)
    where a.branch = $3 and a.server_start = $4 and a.checkpoint = $5::text::pg_lsn
      -- Before epoch tracking, a missing row implied the legacy epoch.
      and (a.replay_epoch = $10 or exists (
          select from @schema@.__etl_replay_epochs old where old.table_name = a.table_name
      ))
    on conflict (table_name) do update set
        owner_pipeline = excluded.owner_pipeline,
        source_generation = excluded.source_generation,
        claim_generation = excluded.claim_generation,
        source_relation = excluded.source_relation,
        physical_key = excluded.physical_key,
        object_id = excluded.object_id
    where e.replay_epoch = excluded.replay_epoch and e.pending_replay_epoch is null
      and e.owner_pipeline is null and e.source_generation is null and e.claim_generation is null
      and e.source_relation is null and e.object_id is null and e.physical_key is null
    returning table_name
)
select (select count(*) from approved), (select count(*) from adopted)
