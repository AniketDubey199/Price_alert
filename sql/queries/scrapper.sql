-- name: ClaimDueWatches :many
WITH CTE_watches as (
    select id from watches
    where is_active = TRUE and next_check_at <= NOW() order by next_check_at asc limit sqlc.arg(batch_size) 
    for update skip locked
)
Update watches set next_check_at = Now() + interval '1 second'*check_interval_sec
from CTE_watches as ctw where ctw.id = watches.id returning watches.*;

-- name: UpdateWatchCurrentPrice :exec
Update watches set current_price = $2 where id = $1 ;

