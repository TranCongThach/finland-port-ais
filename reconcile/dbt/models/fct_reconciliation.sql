-- Một dòng cho mỗi mốc ATA/ATD, và mỗi sự kiện không có mốc tương ứng.
select
    outcome_id,
    cast(day as date) as day,
    outcome,
    kind,
    kind like '%anchor' as experimental,          -- quy tắc neo còn thử nghiệm, không tính vào kết quả chính
    mmsi,
    ship_name,
    actual_locode,
    to_timestamp(actual_time) as actual_time,
    event_locode,
    to_timestamp(event_time) as event_time,
    to_timestamp(detected_time) as detected_time,
    (event_time - actual_time) / 60 as diff_minutes,           -- âm: AIS thấy trước giờ được ghi
    (detected_time - event_time) / 60 as detect_minutes,
    event_locode is not distinct from actual_locode as same_port,
    in_port_calls,
    reason,
    port_calls_file,
    cast(computed_at as timestamptz) as computed_at
from read_json('{{ var("outcomes") }}', format = 'newline_delimited', columns = {
    outcome_id: 'VARCHAR', day: 'VARCHAR', outcome: 'VARCHAR', kind: 'VARCHAR', mmsi: 'BIGINT', ship_name: 'VARCHAR',
    actual_locode: 'VARCHAR', actual_time: 'DOUBLE', event_locode: 'VARCHAR', event_time: 'DOUBLE',
    detected_time: 'DOUBLE', reason: 'VARCHAR', in_port_calls: 'BOOLEAN', port_calls_file: 'VARCHAR',
    computed_at: 'VARCHAR'
})
