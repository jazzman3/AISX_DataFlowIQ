select id, dataset, created_at, upstream_version, row_count
from {{ source('control', 'versions') }}
