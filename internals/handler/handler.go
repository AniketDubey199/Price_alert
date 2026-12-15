package handler

import (
	"errors"
	"strconv"

	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/queue"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type CreateWatch struct {
	User_email         string  `json:"user_email" validate:"required,email"`
	Telegram_chat_id   string  `json:"telegram_chat_id"`
	Url                string  `json:"url" validate:"required,http_url"`
	Css_selector       string  `json:"css_selector" validate:"required"`
	Target_price       float64 `json:"target_price" validate:"required,gt=0"`
	Check_interval_sec int     `json:"check_interval_sec" validate:"omitempty,gte=60"`
}

type UpdateWatch struct {
	Target_Price       *float64 `json:"target_price" validate:"omitempty,gt=0"`
	Check_interval_sec *int     `json:"check_interval_sec" validate:"omitempty,gte=60"`
	Is_active          *bool    `json:"is_active"`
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

func (h *Jobhandler) ListActiveWatches(c fiber.Ctx) error {
	limit := c.Query("limit", "20")
	intlimit, _ := strconv.Atoi(limit)
	offset := c.Query("offset", "0")
	intoffset, _ := strconv.Atoi(offset)

	watches, err := h.queries.ListWatches(c.Context(), db.ListWatchesParams{
		Limit:  int32(intlimit),
		Offset: int32(intoffset),
	})
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(watches)
}

func (h *Jobhandler) GetWatchesById(c fiber.Ctx) error {
	var id pgtype.UUID
	if err := id.Scan(c.Params("id")); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "cannot get the id (get jobs by ID)",
		})
	}

	watch, err := h.queries.GetWatchByID(c.Context(), id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "No data found",
			})
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(watch)
}

func (h *Jobhandler) GetPriceHistoryById(c fiber.Ctx) error {
	var id pgtype.UUID
	if err := id.Scan(c.Params("id")); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "cannot get the id (get jobs by ID)",
		})
	}
	_, err := h.queries.GetWatchByID(c.Context(), id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "No data found",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	limit := c.Query("limit", "50")
	intlimit, _ := strconv.Atoi(limit)
	offset := c.Query("offset", "0")
	intoffset, _ := strconv.Atoi(offset)

	prices, err := h.queries.GetPriceHistory(c.Context(), db.GetPriceHistoryParams{
		WatchID: id,
		Limit:   int32(intlimit),
		Offset:  int32(intoffset),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "No data found",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(prices)
}

func (h *Jobhandler) DeactivateWatch(c fiber.Ctx) error {
	var id pgtype.UUID
	if err := id.Scan(c.Params("id")); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "cannot get the id (get jobs by ID)",
		})
	}
	number, err := h.queries.DeactivateWatch(c.Context(), id)
	if number == 0 {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"message": "No Active watches for this id",
		})
	}
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Cannot Deactivate the given watch",
		})
	}
	return c.Status(fiber.StatusNoContent).JSON(number)
}

func (h *Jobhandler) UpdateWatch(c fiber.Ctx) error {
	var id pgtype.UUID
	if err := id.Scan(c.Params("id")); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "cannot get the id (get jobs by ID)",
		})
	}
	var req UpdateWatch
	if err := c.Bind().JSON(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid body",
		})
	}
	if req.Check_interval_sec == nil && req.Is_active == nil && req.Target_Price == nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid body",
		})
	}
	if err := h.validator.Struct(req); err != nil {
		errors := err.(validator.ValidationErrors)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errors.Error(),
		})
	}

	var targetprice pgtype.Numeric

	params := db.UpdateWatchParams{ID: id}
	if req.Check_interval_sec != nil {
		params.CheckIntervalSec = pgtype.Int4{
			Int32: int32(*req.Check_interval_sec),
			Valid: true,
		}
	}
	if req.Is_active != nil {
		params.IsActive = pgtype.Bool{
			Bool:  *req.Is_active,
			Valid: true,
		}
	}
	if req.Target_Price != nil {
		if err := targetprice.Scan(strconv.FormatFloat(*req.Target_Price, 'f', -1, 64)); err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": err.Error(),
			})
		}
		params.TargetPrice = targetprice
	}

	watches, err := h.queries.UpdateWatch(c.Context(), params)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "No data found",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(watches)
}

func (h *Jobhandler) GetAlertLogs(c fiber.Ctx) error {
	limit := c.Query("limit", "50")
	intlimit, _ := strconv.Atoi(limit)
	offset := c.Query("offset", "0")
	intoffset, _ := strconv.Atoi(offset)

	var id pgtype.UUID
	if err := id.Scan(c.Params("id")); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "cannot get the id (get jobs by ID)",
		})
	}
	_, err := h.queries.GetWatchByID(c.Context(), id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "No data found",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	logs, err := h.queries.GetAlertLogByWatchId(c.Context(), db.GetAlertLogByWatchIdParams{
		WatchID: id,
		Limit:   int32(intlimit),
		Offset:  int32(intoffset),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "cannot find the row",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(logs)
}

func (h *Jobhandler) GetSystemStats(c fiber.Ctx) error {
	data, err := h.queries.GetSystemStats(c.Context())
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
	return c.Status(fiber.StatusOK).JSON(data)
}
