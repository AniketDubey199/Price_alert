package handler

import (
	"strconv"

	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/queue"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgtype"
)

type CreateWatch struct {
	User_email         string  `json:"email" validate:"required,email"`
	Telegram_chat_id   string  `json:"chat_id"`
	Url                string  `json:"url" validate:"required,http_url"`
	Css_selector       string  `json:"css_selector" validate:"required"`
	Target_price       float64 `json:"target_price" validate:"required,gt=0"`
	Check_interval_sec int     `json:"check_interval_sec" validate:"omitempty,gte=60"`
}

type Jobhandler struct {
	queries   *db.Queries
	client    *queue.Client
	validator *validator.Validate
}

func NewJobHandler(queries *db.Queries, validate *validator.Validate) *Jobhandler {
	return &Jobhandler{
		queries:   queries,
		validator: validate,
	}
}

func (h *Jobhandler) CreateWatch(c fiber.Ctx) error {
	var req CreateWatch
	if err := c.Bind().JSON(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid body",
		})
	}
	err := h.validator.Struct(req)
	if err != nil {
		errors := err.(validator.ValidationErrors)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errors.Error(),
		})
	}
	var targetprice pgtype.Numeric
	if err := targetprice.Scan(strconv.FormatFloat(req.Target_price, 'f', -1, 64)); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	watches, err := h.queries.CreateWatch(c.Context(), db.CreateWatchParams{
		UserEmail: req.User_email,
		TelegramChatID: pgtype.Text{
			String: req.Telegram_chat_id,
			Valid:  req.Telegram_chat_id != "",
		},
		Url:              req.Url,
		CssSelector:      req.Css_selector,
		TargetPrice:      targetprice,
		CheckIntervalSec: int32(req.Check_interval_sec),
	})
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	return c.Status(fiber.StatusCreated).JSON(watches)
}
