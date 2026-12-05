-- name: CreateWatch :one
Insert into watches (user_email, telegram_chat_id , url , css_selector , target_price , check_interval_sec) 
values ($1 , $2 , $3 , $4 , $5 , $6) returning *;

-- name: ListWatches :many
Select * from watches where is_active = TRUE order by created_at desc limit $1 offset $2 ;

-- name: GetWatchByID :one
Select * from watches where id = $1;

-- name: DeactivateWatch :exec
Update watches set is_active = FALSE where id = $1 ;

-- name: GetPriceHistory :many
Select * from price_history where watch_id = $1 order by checked_at desc limit $2 offset $3;

-- name: ClaimDueWatches :many
