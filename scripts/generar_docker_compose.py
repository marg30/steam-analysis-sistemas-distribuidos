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
    image: joiner:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
    volumes:
    - ./src/joiner/config.ini:/config.ini
"""

SERVICE_MAP = {
    "joiner": BASE_JOINER,
}

def generate_server_service(services: dict):
    env_vars = ""
    depends_on = ""
    for s, config in services.items():
        service_name = s
        amount = int(config["amount"])
        env_vars += f"- {service_name.upper()}_AMOUNT={amount}\n"
        for i in range(amount):
            if i == 0:
                depends_on += f"{service_name}{i+1}:\n        condition: service_started\n"
            else:
                depends_on += f"      {service_name}{i+1}:\n        condition: service_started\n"
    return BASE_SERVER.format(env_vars=env_vars, depends_on=depends_on)

def generate_docker_compose(config: dict):
    base = BASE_COMPOSE.format(data_dir=config["general_config"]["data_dir"])
    services = config["services_config"]
    server = generate_server_service(services)
    base += server
    for s, config in services.items():
        template = SERVICE_MAP.get(s)
        if not template:
            raise ValueError(f"Service {s} not found")
        for i in range(int(config["amount"])):
            base += template.format(id=i+1)
    return base

if __name__ == "__main__":
    config_path = sys.argv[1]
    output_path = sys.argv[2]
    config = load_yaml(config_path)
    result = generate_docker_compose(config)
    with open(output_path, "w") as file:
        file.write(result)
