-- name: CreateWatch :one
Insert into watches (user_email, telegram_chat_id , url , css_selector , target_price , check_interval_sec) values ($1 , $2 , $3 , $4 , $5 , $6) returning *;