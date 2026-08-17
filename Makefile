.PHONY: help build build-spark build-flink start start-spark start-flink stop logs logs-spark logs-flink clean

help:
	@echo "Available commands:"
	@echo ""
	@echo "  Build:"
	@echo "    build         - Build all Docker images (both engines + shared services)"
	@echo "    build-spark   - Build only Spark engine + shared images"
	@echo "    build-flink   - Build only Flink engine + shared images"
	@echo ""
	@echo "  Run (choose ONE engine):"
	@echo "    start-spark   - Start Kafka + producer + consumer + Spark engine"
	@echo "    start-flink   - Start Kafka + producer + consumer + Flink engine"
	@echo ""
	@echo "  Operate:"
	@echo "    stop          - Stop all services (both profiles)"
	@echo "    logs          - Tail logs for all running services"
	@echo "    logs-spark    - Tail logs for the Spark streaming job"
	@echo "    logs-flink    - Tail logs for the Flink TaskManager (job stdout lives here)"
	@echo "    clean         - Remove containers, volumes, and dangling images"

build: build-spark build-flink

build-spark:
	docker-compose --profile spark build

build-flink:
	docker-compose --profile flink build

start: start-spark

start-spark:
	docker-compose --profile spark up -d
	@echo ""
	@echo "Spark engine started."
	@echo "  Kafka UI:          http://localhost:8080"
	@echo "  Spark Master UI:   http://localhost:8081"
	@echo "  Spark Worker UI:   http://localhost:8082"
	@echo "  Check status:      docker-compose ps"
	@echo "  Tail engine logs:  make logs-spark"

start-flink:
	docker-compose --profile flink up -d
	@echo ""
	@echo "Flink engine started."
	@echo "  Kafka UI:              http://localhost:8080"
	@echo "  Flink JobManager UI:   http://localhost:8083"
	@echo "  Check status:          docker-compose ps"
	@echo "  Tail engine logs:      make logs-flink"

stop:
	docker-compose --profile spark --profile flink down

logs:
	docker-compose logs -f

logs-spark:
	docker-compose logs -f spark-streaming

logs-flink:
	docker-compose logs -f flink-taskmanager flink-streaming

clean:
	docker-compose --profile spark --profile flink down -v
	docker system prune -f
