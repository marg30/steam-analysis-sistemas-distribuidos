import json
import random
import re
import sys

SERVICES_TO_MONITOR_REGEX = r"^\s{2}((?!testing_net|rabbitmq|client[a-zA-Z0-9_]*)[a-zA-Z0-9_]+):\s*$"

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
    volumes:
      - ./src/mom/00-loaddefinitions.conf:/etc/rabbitmq/conf.d/00-loaddefinitions.conf
      - ./src/mom/definitions.json:/etc/rabbitmq/definitions.json
    healthcheck:
      test: ["CMD", "curl", "-f", "http://rabbitmq:15672"]
      interval: 10s
      timeout: 5s
      retries: 10
"""

BASE_SERVER = """
  server:
    container_name: server
    entrypoint: python3 /main.py
    environment:
    - PYTHONUNBUFFERED=1
    - NODE_NAME=server
    {env_vars}
    image: server:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
    volumes:
    - ./src/server/config.ini:/config.ini
    links:
      - rabbitmq
"""


BASE_CLIENT = """
  client{id}:
    container_name: client{id}
    image: client:latest
    entrypoint: python3 /main.py
    environment:
    - PYTHONUNBUFFERED=1
    - NODE_NAME=client{id}
{env_vars}
    networks:
    - testing_net
    volumes:
    - ./src/client/config.ini:/config.ini
    - ./{data_dir}:/data
    depends_on:
      server:
        condition: service_started
"""

BASE_JOINER = """
  joiner{id}:
    container_name: joiner{id}
    image: joiner:latest
    entrypoint: python3 /main.py
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_NAME=joiner{id}
      - ROUTING_KEY={id}
      - OUTPUT_QUEUE=genre_filter
      - MAX_WORKERS=4
      - PRE_AMOUNT=1
      - POST_AMOUNT={post_amount}
      - NODE_ID={id}
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
    volumes:
    - ./src/joiner/config.ini:/config.ini
    - ./meta_data/joiner{id}:/meta_data
    - ./data/joiner{id}:/data
"""

BASE_FILTER = """
  {name}:
    container_name: {name}
    image: {image_name}:latest
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/filters/{filter_name}/config.ini:/config.ini
    - ./meta_data/{name}:/meta_data
    depends_on:
      rabbitmq:
        condition: service_healthy
    environment:
    - NODE_ID={id}
    - NODE_NAME={name}
    - PRE_AMOUNT={pre_amount}
"""

BASE_FILTER_CONSUMERS = """
    - CONSUMERS={consumers}
"""

GENRE_FILTER_CONSUMERS = """
    - INDIE_SHOOTER_CONSUMERS={indie_shooter_consumers}
    - INDIE_CONSUMERS={indie_consumers}
"""

SENTIMENT_FILTER_CONSUMERS = """
    - INDIE_POSITIVE_CONSUMERS={indie_positive_consumers}
    - SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS={shooter_negative_for_query_5_consumers}
    - SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS={shooter_negative_for_language_consumers}
"""

BASE_QUERY = """
  {name}:
    container_name: {name}
    image: {image_name}:latest
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_ID={id}
      - NODE_NAME={name}
      - PRE_AMOUNT={pre}
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/{folder}/config.ini:/config.ini
    - ./meta_data/{name}:/meta_data

    depends_on:
      rabbitmq:
        condition: service_healthy
"""

BASE_ACCUMULATOR = """
  {name}:
    container_name: {name}
    image: queryaccumulator:latest
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_ID={id}
      - NODE_NAME={name}
      - PRE_AMOUNT={pre}
      - POST_AMOUNT={post}
      - ACCUMULATOR_TYPE={type}
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/accumulators/config.ini:/config.ini
    - ./meta_data/{name}:/meta_data
    depends_on:
      rabbitmq:
        condition: service_healthy
"""

BASE_SUPERVISOR = """
  {name}:
    container_name: {name}
    image: supervisor:latest
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/supervisor/config.ini:/config.ini
    - /var/run/docker.sock:/var/run/docker.sock
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_ID={id}
      - NODE_NAME={name}
      - NODES_TO_CHECK={nodes_to_check}
"""

def generate_server_service(services: dict):
    env_vars = ""
    is_first_env = True
    for s, config in services.items():
        service_name = s
        if service_name in ('filter', 'accumulator'):
           continue
        amount = int(config["amount"])
        if is_first_env:
          env_vars += f"- {service_name.upper()}_AMOUNT={amount}\n"
          is_first_env = False
        else:
          env_vars += f"    - {service_name.upper()}_AMOUNT={amount}\n"

    for pre in ["platform", "genre"]:
      amount = int(services["filter"][pre]["amount"])
      # amount = sum(int(services["filter"][x]["subfilters"][pre]) for x in services["filter"])
      env_vars += f"    - {pre.upper()}_AMOUNT={amount}\n"
    return BASE_SERVER.format(env_vars=env_vars)

def generate_client_service(clients: list):
    clients_config=""
    for idx, config in enumerate(clients, 1):
        env_vars = ""
        env_vars += f"    - CLIENT_ID={idx}\n"
        env_vars += f"    - GAMES_FNAME={config['games_fname']}\n"
        env_vars += f"    - REVIEWS_FNAME={config['reviews_fname']}\n"
        env_vars += f"    - GAMES_BATCH_SIZE={config['games_batch_size']}\n"
        env_vars += f"    - REVIEWS_BATCH_SIZE={config['reviews_batch_size']}\n"
        if idx == 1:
            env_vars += f"    - SEND_TWICE=true\n"
        clients_config += BASE_CLIENT.format(id=idx, env_vars=env_vars,data_dir=config["data_dir_path"])
    return clients_config

def generate_joiner_service(services: dict):
    base = ""
    post_amount = int(services["filter"]["genre"]["amount"])
    # post_amount = sum(int(services["filter"][x]["subfilters"]["genre"]) for x in services["filter"] if x != "amount")
    for i in range(int(services["joiner"]["amount"])):
        base += BASE_JOINER.format(id=i+1, post_amount=post_amount)
    return base

def generate_filter_service(services: dict):
    base = ""
    filters = config["services_config"]["filter"]
    get_total_filters = lambda x: int(filters[x]["amount"])
    for filter_name, filter_config in filters.items():
        amount = filter_config["amount"]
        for i in range(amount):
          if filter_name == 'genre':
            pre_amount = int(services["joiner"]["amount"])
            consumers = GENRE_FILTER_CONSUMERS.format(
                indie_shooter_consumers=get_total_filters("sentiment"),
                indie_consumers=get_total_filters("year")
            )
          elif filter_name == 'year':
            pre_amount = get_total_filters("genre")
            consumers = BASE_FILTER_CONSUMERS.format(
                consumers=services["accumulator"]["query2"]["amount"],
            )
          elif filter_name == 'sentiment':
            pre_amount = get_total_filters("genre")
            consumers = SENTIMENT_FILTER_CONSUMERS.format(
              indie_positive_consumers=services["accumulator"]["query3"]["amount"],
              shooter_negative_for_query_5_consumers=services["accumulator"]["query5"]["amount"],
              shooter_negative_for_language_consumers=get_total_filters("language"),
            )
          elif filter_name == 'language':
            pre_amount = get_total_filters("sentiment")
            consumers = BASE_FILTER_CONSUMERS.format(
                consumers=services["query4"]["amount"],
            )
          else: 
            pre_amount=1
            consumers = BASE_FILTER_CONSUMERS.format(
                consumers=services["query1"]["amount"],
            )
          
          base += BASE_FILTER.format(
              id=i+1,
              name=f'{filter_name}_filter{i+1}',
              filter_name= f'{filter_name}_filter',
              image_name=f'{filter_name}-filter',
              pre_amount=pre_amount
          ).rstrip()
          base += consumers
    return base

def generate_accumulator_service(services: dict):
    TYPE_MAP = {
        "query2": "top_reviews",
        "query3": "top_indie_positive",
        "query5": "percentile_reviews",
    }
    PRE_MAP = {
        "query2": "year",
        "query3": "sentiment",
        "query5": "sentiment",
    }
    base = ""
    for accumulator_type, config in services["accumulator"].items():
        amount = int(config["amount"])
        post = int(services[accumulator_type]["amount"])
        pre = int(services["filter"][PRE_MAP[accumulator_type]]["amount"])
        for i in range(amount):
            name = f"accumulator_{accumulator_type}_{i+1}"
            base += BASE_ACCUMULATOR.format(
                name=name,
                id=i+1,
                pre=pre,
                post=post,
                type=TYPE_MAP[accumulator_type]
            )
    return base

SERVICE_MAP = {
    "joiner": generate_joiner_service,
    "filter": generate_filter_service,
    "accumulator": generate_accumulator_service,
}

def generate_docker_compose(config: dict):
    base = BASE_COMPOSE
    services = config["services_config"]
    base += generate_server_service(services)
    base += generate_client_service(config["clients_config"])
    for s, _ in services.items():
        if "query" in s:
           continue
        base += SERVICE_MAP[s](services)
    for query_name, pre_dependency in [
        ("query_1", int(services["filter"]["platform"]["amount"])),
        ("query_2", int(services["accumulator"]["query2"]["amount"])),
        ("query_3", int(services["accumulator"]["query3"]["amount"])),
        ("query_4", int(services["filter"]["language"]["amount"])),
        ("query_5", int(services["accumulator"]["query5"]["amount"])),
    ]:
      for i in range(int(services[query_name.replace("_", "")]["amount"])):
          base += BASE_QUERY.format(
              id=i+1,
              name=f"{query_name.replace('_', '')}_{i+1}",
              image_name=query_name.replace('_', ''),
              folder=query_name,
              pre=pre_dependency
          )
    services_to_monitor = re.findall(SERVICES_TO_MONITOR_REGEX, base, re.MULTILINE)
    services_to_monitor += [f"supervisor_{i}" for i in range(1, int(config["general_config"]["supervisors_amount"])+1)]
    for i in range(1, int(config["general_config"]["supervisors_amount"])+1):
      random.shuffle(services_to_monitor)
      base += BASE_SUPERVISOR.format(
          id=i,
          name=f"supervisor_{i}",
          nodes_to_check=",".join(services_to_monitor)
      )
    return base

if __name__ == "__main__":
    config_path = sys.argv[1]
    output_path = sys.argv[2]
    with open(config_path, "r") as config_path:
      config = json.load(config_path)
      result = generate_docker_compose(config)
      with open(output_path, "w") as file:
          file.write(result)
