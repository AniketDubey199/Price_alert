package handler

import (
	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/queue"
)

type Jobhandler struct {
	queries *db.Queries
	client  *queue.Client
}

func NewJobHandler(queries *db.Queries) *Jobhandler {
	return &Jobhandler{
		queries: queries,
	}
}
