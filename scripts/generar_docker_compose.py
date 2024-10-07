import sys
from yaml_utils import load_yaml

BASE_COMPOSE = """
name: steam-analysis
networks:
  testing_net:
    ipam:
      config:
      - subnet: 172.25.125.0/24
      driver: default
services:
  rabbitmq:
    container_name: rabbitmq
    image: rabbitmq-node:latest
    networks:
    - testing_net
    ports:
      - 15672:15672
    healthcheck:
      test: ["CMD", "curl", "-f", "http://rabbitmq:15672"]
      interval: 10s
      timeout: 5s
      retries: 10
  client:
    container_name: client1
    image: client:latest
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/client/config.ini:/config.ini
    - ./{data_dir}:/data
    depends_on:
      server:
        condition: service_started
"""

BASE_SERVER = """
  server:
    container_name: server
    entrypoint: python3 /main.py
    environment:
    - PYTHONUNBUFFERED=1
    {env_vars}
    image: server:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
      {depends_on}
    volumes:
    - ./src/server/config.ini:/config.ini
    links:
      - rabbitmq
"""

BASE_JOINER = """
  joiner{id}:
    container_name: joiner{id}
    entrypoint: python3 -m src.joiner.main
    environment:
      - PYTHONUNBUFFERED=1
      - ROUTING_KEY={id}
      - OUTPUT_QUEUE=output_joiner
      - MAX_WORKERS=4
      - PRE_AMOUNT=1
      - POST_AMOUNT={post_amount}
    image: joiner:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
    volumes:
    - ./src/joiner/config.ini:/config.ini
"""

BASE_FILTER = """
  filter{id}:
    container_name: filter{id}
    image: filter:latest
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/filter/config.ini:/config.ini
    environment:
    - GENRE_FILTER_INPUT=queue
    - GENRE_FILTER_INPUT_NAME=output_joiner
    - GENRE_FILTER_OUTPUT_QUEUES=indie_queue,indie_shooter_queue
    - YEAR_FILTER_INPUT=queue
    - YEAR_FILTER_INPUT_NAME=indie_queue
    - YEAR_FILTER_OUTPUT_QUEUES=year_output_queue
    - SENTIMENT_FILTER_INPUT=queue
    - SENTIMENT_FILTER_INPUT_NAME=indie_shooter_queue
    - SENTIMENT_FILTER_OUTPUT_QUEUES=indie_positive_queue,shooter_positive_queue,shooter_negative_queue
    - LANGUAGE_FILTER_INPUT=queue
    - LANGUAGE_FILTER_INPUT_NAME=shooter_positive_queue
    - LANGUAGE_FILTER_OUTPUT_QUEUES=language_output_queue
    depends_on:
      rabbitmq:
        condition: service_healthy
"""

def generate_server_service(services: dict):
    env_vars = ""
    depends_on = ""
    is_first_env = True
    is_first_depends = True
    for s, config in services.items():
        service_name = s
        amount = int(config["amount"])
        if is_first_env:
          env_vars += f"- {service_name.upper()}_AMOUNT={amount}\n"
          is_first_env = False
        else:
          env_vars += f"    - {service_name.upper()}_AMOUNT={amount}\n"
        for i in range(amount):
            if is_first_depends:
                depends_on += f"{service_name}{i+1}:\n        condition: service_started\n"
                is_first_depends = False
            else:
                depends_on += f"      {service_name}{i+1}:\n        condition: service_started\n"
    return BASE_SERVER.format(env_vars=env_vars, depends_on=depends_on)

def generate_joiner_service(services: dict):
    base = ""
    post_amount = int(services[services["joiner"]["post_process"]]["amount"])
    for i in range(int(services["joiner"]["amount"])):
        base += BASE_JOINER.format(id=i+1, post_amount=post_amount)
    return base

def generate_filter_service(services: dict):
    base = ""
    for i in range(int(services["filter"]["amount"])):
        base += BASE_FILTER.format(id=i+1)
    return base


SERVICE_MAP = {
    "joiner": generate_joiner_service,
    "filter": generate_filter_service,
}

def generate_docker_compose(config: dict):
    base = BASE_COMPOSE.format(data_dir=config["general_config"]["data_dir"])
    services = config["services_config"]
    server = generate_server_service(services)
    base += server
    for s, config in services.items():
        base += SERVICE_MAP[s](services)
    return base

if __name__ == "__main__":
    config_path = sys.argv[1]
    output_path = sys.argv[2]
    config = load_yaml(config_path)
    result = generate_docker_compose(config)
    with open(output_path, "w") as file:
        file.write(result)
