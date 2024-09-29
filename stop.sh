#!/bin/bash
docker compose -f src/docker-compose-dev.yaml stop -t 1
docker compose -f src/docker-compose-dev.yaml down
