include .env

migrate-up:
	migrate -path migrations -database "postgres://${POSTGRES_USER}:${POSTGRES_PASS}@localhost:5432/${POSTGRES_DB}?sslmode=disable" up
migrate-down:
	migrate -path migrations -database "postgres://${POSTGRES_USER}:${POSTGRES_PASS}@localhost:5432/${POSTGRES_DB}?sslmode=disable" down
migrate-down1:
	migrate -path migrations -database "postgres://${POSTGRES_USER}:${POSTGRES_PASS}@localhost:5432/${POSTGRES_DB}?sslmode=disable" down 1
migrate-force:
	migrate -path migrations -database "postgres://${POSTGRES_USER}:${POSTGRES_PASS}@localhost:5432/${POSTGRES_DB}?sslmode=disable" force 1
runapi:
	go run cmd/api/main.go
runscrapper:
	go run cmd/scrapper/main.go
runconsumer:
	go run cmd/consumer/main.go