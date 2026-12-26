-- Mỗi sự kiện chỉ được ghép với một mốc, và lệch không quá 60 phút.
select mmsi, kind, event_time
from {{ ref('fct_reconciliation') }}
where outcome = 'hit'
group by mmsi, kind, event_time
having count(*) > 1 or max(abs(diff_minutes)) > 60
