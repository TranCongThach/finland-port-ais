-- Chất lượng nhận biết theo ngày và loại sự kiện.
select
    day,
    kind,
    experimental,
    count(*) filter (outcome = 'hit') as hits,
    count(*) filter (outcome = 'missed') as missed,
    count(*) filter (outcome = 'excluded') as excluded,
    count(*) filter (outcome = 'extra') as extra,
    count(*) filter (outcome = 'extra' and in_port_calls and event_locode is not null) as extra_to_check,
    hits / nullif(hits + missed, 0) as recall,
    count(*) filter (outcome = 'hit' and abs(diff_minutes) <= 5) as within_5_min,
    count(*) filter (outcome = 'hit' and abs(diff_minutes) <= 10) as within_10_min,
    median(diff_minutes) filter (outcome = 'hit') as median_diff_minutes,
    median(detect_minutes) filter (outcome = 'hit') as median_detect_minutes
from {{ ref('fct_reconciliation') }}
group by day, kind, experimental
