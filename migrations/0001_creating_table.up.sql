CREATE TABLE watches(
    id uuid primary key default gen_random_uuid(),
    user_email TEXT not null,
    telegram_chat_id TEXT,
    url TEXT not null,
    css_selector TEXT not null,
    target_price NUMERIC(10,2) not null,
    current_price NUMERIC(10,2),
    check_interval_sec int not null default 300,
    next_check_at TIMESTAMPTZ not null default NOW(),
    is_active boolean not null default TRUE,
    created_at TIMESTAMPTZ not null default NOW()
);

create index fast_fetch on watches(next_check_at) where is_active = TRUE;

CREATE TABLE price_history(
    id BIGSERIAL primary key,
    watch_id UUID not null references watches(id) on delete cascade,
    price NUMERIC(10,2) not null,
    checked_at TIMESTAMPTZ not null default NOW()
);

create index fast_fetch_one on price_history(watch_id , checked_at desc);

CREATE TABLE alert_logs(
    id uuid primary key default gen_random_uuid(),
    watch_id uuid not null references watches(id) on delete cascade,
    triggered_price NUMERIC(10,2) not null,
    channel TEXT not null,
    status TEXT not null,
    error_msg TEXT ,
    created_at TIMESTAMPTZ not null default NOW()
);

