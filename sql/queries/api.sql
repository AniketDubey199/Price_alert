-- name: CreateWatch :one
Insert into watches (user_email, telegram_chat_id , url , css_selector , target_price , check_interval_sec) 
values ($1 , $2 , $3 , $4 , $5 , coalesce(nullif(sqlc.arg(check_interval_sec)::int,0),300)) returning *;

-- name: ListWatches :many
Select * from watches where is_active = TRUE order by created_at desc limit $1 offset $2 ;

-- name: GetWatchByID :one
Select * from watches where id = $1 and is_active = TRUE;

-- name: DeactivateWatch :execrows
Update watches set is_active = FALSE where id = $1 and is_active = TRUE;

-- name: GetPriceHistory :many
Select * from price_history where watch_id = $1 order by checked_at desc limit $2 offset $3;

-- name: UpdateWatch :one
Update watches set 
is_active = coalesce(sqlc.narg(is_active),is_active),
target_price = coalesce(sqlc.narg(target_price),target_price) ,
check_interval_sec = coalesce(sqlc.narg(check_interval_sec)::int,check_interval_sec)
where id = $1
returning *;

-- name: GetAlertLogByWatchId :many
SELECT * from alert_logs where watch_id = $1 order by created_at desc limit $2 offset $3;

-- name: GetSystemStats :one
with CTE_watches as (
    select ( select count(*) from watches where is_active = TRUE )as active_watches , 
    (select count(*) from watches where is_active = FALSE ) as inactive_watches 
),
CTE_totalPrice as (
    select count(*) as total_price_checks from price_history
),
CTE_AlertLogs as (
    select (select count(*) from alert_logs where status = 'SENT')as alerts_sent , 
    (select count(*) from alert_logs where status = 'FAILED')
    as alerts_failed
)
select ctw.active_watches , ctw.inactive_watches,
ctp.total_price_checks , cta.alerts_failed , cta.alerts_sent
from CTE_watches as ctw , CTE_AlertLogs as cta , CTE_totalPrice as ctp;