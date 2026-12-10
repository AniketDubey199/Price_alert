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