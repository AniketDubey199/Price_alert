package routes

import (
	"github.com/AniketDubey199/internals/handler"
	"github.com/gofiber/fiber/v3"
)

func RouteHandling(app *fiber.App, handler *handler.Jobhandler) {
	jobs := app.Group("/watches")
	jobs.Post("/watch", handler.CreateWatch)
	jobs.Get("/watches", handler.ListActiveWatches)
	jobs.Get("/:id", handler.GetWatchesById)
	jobs.Delete("/:id", handler.DeactivateWatch)
	jobs.Patch("/:id", handler.UpdateWatch)
}
