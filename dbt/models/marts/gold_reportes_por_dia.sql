select
    receivedate,
    count(*) as total_reportes,
    count(*) filter (where serious = '1') as casos_graves
from {{ ref('stg_reportes') }}
group by receivedate