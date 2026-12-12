-- name: InsertPriceHistory :copyfrom
INSERT into price_history (watch_id , price , checked_at)
values ($1 , $2 , $3) ;

-- name: InsertAlertLog :one
INSERT into alert_logs (watch_id , triggered_price , channel , status , error_msg)
values ($1 , $2 , $3 , $4 , $5) returning *;


