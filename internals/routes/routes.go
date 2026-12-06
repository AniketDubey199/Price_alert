package routes

import (
	"github.com/AniketDubey199/internals/handler"
	"github.com/gofiber/fiber/v3"
)

func RouteHandling(app *fiber.App, handler *handler.Jobhandler) {
	jobs := app.Group("/watches")
	jobs.Post("/watch", handler.CreateWatch)
}
