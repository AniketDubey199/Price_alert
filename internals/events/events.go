package events

import (
	"time"
)

type PriceChecked struct {
	EventId          string    `json:"event_id"`
	WatchId          string    `json:"watch_id"`
	UserEmail        string    `json:"user_email" validate:"required,email"`
	Telegram_Chat_Id string    `json:"telegram_chat_id"`
	Url              string    `json:"url" validate:"required,http_url"`
	TargetPrice      float64   `json:"target_price"`
	ScrapedPrice     float64   `json:"scraped_price"`
	CheckedAt        time.Time `json:"checked_at"`
}

type AlertsTriggered struct {
	WatchID          string        `json:"watch_id"`
	UserEmail        string        `json:"user_email" validate:"required,email"`
	Telegram_Chat_Id string        `json:"telegram_chat_id"`
	Url              string        `json:"url" validate:"required,http_url"`
	TargetPrice      float64       `json:"target_price"`
	TriggeredPrice   float64       `json:"triggered_price"`
	TriggeredAt      time.Duration `json:"triggered_at"`
}
