SHELL := /bin/bash
PWD := $(shell pwd)

default: build

all:

docker-image:
	docker build -f ./src/pika-base.dockerfile -t "rabbitmq-python-base:0.0.1" .
	docker build -f ./src/mom/Dockerfile -t "rabbitmq-node:latest" .
	docker build -f ./src/server/Dockerfile -t "server:latest" .
	docker build -f ./src/client/Dockerfile -t "client:latest" .
	docker build -f ./src/filters/genre_filter/Dockerfile -t "genre-filter:latest" .
	docker build -f ./src/filters/language_filter/Dockerfile -t "language-filter:latest" .
	docker build -f ./src/filters/platform_filter/Dockerfile -t "platform-filter:latest" .
	docker build -f ./src/filters/sentiment_filter/Dockerfile -t "sentiment-filter:latest" .
	docker build -f ./src/filters/year_filter/Dockerfile -t "year-filter:latest" .
	docker build -f ./src/joiner/Dockerfile -t "joiner:latest" .
	docker build -f ./src/query_1/Dockerfile -t "query1:latest" .
	docker build -f ./src/query_2/Dockerfile -t "query2:latest" .
	docker build -f ./src/query_3/Dockerfile -t "query3:latest" .
	docker build -f ./src/query_5/Dockerfile -t "query5:latest" .
	docker build -f ./src/query_4/Dockerfile -t "query4:latest" .
	docker build -f ./src/accumulators/Dockerfile -t "queryaccumulator:latest" .
	docker build -f ./src/supervisor/Dockerfile -t "supervisor:latest" .
.PHONY: docker-image

docker-compose-up: docker-image
	docker compose -f docker-compose-dev.yaml up -d --build
.PHONY: docker-compose-up

docker-compose-down:
	docker compose -f docker-compose-dev.yaml stop -t 10
	docker compose -f docker-compose-dev.yaml down
.PHONY: docker-compose-down

docker-compose-down-wo-rabbit:
	docker compose -f docker-compose-dev.yaml stop $(shell docker compose -f docker-compose-dev.yaml ps --services | grep -v rabbitmq)
	docker compose -f docker-compose-dev.yaml rm -f $(shell docker compose -f docker-compose-dev.yaml ps --services | grep -v rabbitmq)
.PHONY: docker-compose-down-wo-rabbit

docker-compose-logs:
	docker compose -f docker-compose-dev.yaml logs -f
.PHONY: docker-compose-logs
