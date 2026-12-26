-- Hệ thống không thể biết một việc trước khi nó xảy ra.
select * from {{ ref('fct_reconciliation') }} where detected_time < event_time
