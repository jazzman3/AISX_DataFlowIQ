select dataset,
       substring(created_at, 1, 10) as day_utc,
       count(*) as pipeline_runs,
       sum(input_count) as input_records,
       sum(rejected_count) as rejected_records,
       sum(case when status = 'blocked' then 1 else 0 end) as blocked_runs,
       sum(accepted_count)::numeric / nullif(sum(input_count), 0) as quality_rate
from {{ source('control', 'runs') }}
group by 1, 2
