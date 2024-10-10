SHELL := /bin/bash
PWD := $(shell pwd)

default: build

all:

docker-image:
	docker build -f ./src/pika-base.dockerfile -t "rabbitmq-python-base:0.0.1" .
	docker build -f ./src/mom/Dockerfile -t "rabbitmq-node:latest" .
	docker build -f ./src/server/Dockerfile -t "server:latest" .
	docker build -f ./src/client/Dockerfile -t "client:latest" .
	docker build -f ./src/filter/Dockerfile -t "filter:latest" .
	docker build -f ./src/joiner/Dockerfile -t "joiner:latest" .
	docker build -f ./src/query_1/Dockerfile -t "query1:latest" .
	docker build -f ./src/query_2/Dockerfile -t "query2:latest" .
	docker build -f ./src/query_3/Dockerfile -t "query3:latest" .
	docker build -f ./src/query_5/Dockerfile -t "query5:latest" .
	docker build -f ./src/query_4/Dockerfile -t "query4:latest" .
.PHONY: docker-image

docker-compose-up: docker-image
	docker compose -f docker-compose-dev.yaml up -d --build
.PHONY: docker-compose-up

docker-compose-down:
	docker compose -f docker-compose-dev.yaml stop -t 10
	docker compose -f docker-compose-dev.yaml down
.PHONY: docker-compose-down

docker-compose-logs:
	docker compose -f docker-compose-dev.yaml logs -f
.PHONY: docker-compose-logs
