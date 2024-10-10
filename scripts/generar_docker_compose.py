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
      - OUTPUT_QUEUE=genre_filter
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
  {name}:
    container_name: {name}
    image: filter:latest
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/filter/config.ini:/config.ini
    environment:
    - NODE_ID={id}
    # GENRE FILTER ENVIRONMENT VARIABLES
    - GENRE_PRE_AMOUNT={genre_pre_amount}
    - INDIE_SHOOTER_CONSUMERS={indie_shooter_consumers}
    - INDIE_CONSUMERS={indie_consumers}

    # YEAR FILTER ENVIRONMENT VARIABLES
    - YEAR_PRE_AMOUNT={year_pre_amount}
    - YEAR_CONSUMERS={year_consumers}

    # SENTIMENT FILTER ENVIRONMENT VARIABLES
    - SENTIMENT_PRE_AMOUNT={sentiment_pre_amount}
    - INDIE_POSITIVE_CONSUMERS={indie_positive_consumers}
    - SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS={shooter_negative_for_query_5_consumers}
    - SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS={shooter_negative_for_language_consumers}

    # LANGUAGE FILTER ENVIRONMENT VARIABLES
    - LANGUAGE_PRE_AMOUNT={language_pre_amount}
    - LANGUAGE_CONSUMERS={language_consumers}

    # PLATFORM FILTER ENVIRONMENT VARIABLES
    - PLATFORM_PRE_AMOUNT={platform_pre_amount}
    - PLATFORM_CONSUMERS={platform_consumers}

    depends_on:
      rabbitmq:
        condition: service_healthy
"""

BASE_QUERY_1 = """
  query1:
    container_name: query1
    entrypoint: python3 /main.py
    image: query1:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq:
        condition: service_healthy
    environment:
      - PYTHONUNBUFFERED=1
      - PRE_AMOUNT={pre}
    volumes:
    - ./src/query_1/config.ini:/config.ini
"""

BASE_QUERY_3 = """
  query3:
    container_name: query3
    entrypoint: python3 /main.py
    image: query3:latest
    networks:
    - testing_net
    depends_on:
      rabbitmq: 
        condition: service_healthy
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_ID=1
      - PRE_AMOUNT={pre}
    volumes:
    - ./src/query_3/config.ini:/config.ini
"""

BASE_QUERY_5 = """
  query5:
    container_name: query5
    image: query5:latest
    environment:
      - PYTHONUNBUFFERED=1
      - NODE_ID=1
      - PRE_AMOUNT={pre}
    entrypoint: python3 /main.py
    networks:
    - testing_net
    volumes:
    - ./src/query_5/config.ini:/config.ini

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

    for pre in ["platform", "genre"]:
      amount = sum(int(services["filter"][x]["subfilters"][pre]) for x in services["filter"] if x != "amount")
      env_vars += f"    - {pre.upper()}_AMOUNT={amount}\n"
    return BASE_SERVER.format(env_vars=env_vars, depends_on=depends_on)

def generate_joiner_service(services: dict):
    base = ""
    post_amount = sum(int(services["filter"][x]["subfilters"]["genre"]) for x in services["filter"] if x != "amount")
    for i in range(int(services["joiner"]["amount"])):
        base += BASE_JOINER.format(id=i+1, post_amount=post_amount)
    return base

def generate_filter_service(services: dict):
    base = ""
    filters = {k: v for k, v in services["filter"].items() if k != "amount"}
    get_total_filters = lambda x: sum(int(filters[f]["subfilters"][x]) for f in filters)
    for i, filter in enumerate([k for k in filters]):
        base += BASE_FILTER.format(
            id=i+1,
            name=filter,
            genre_pre_amount=int(services["joiner"]["amount"]),
            indie_shooter_consumers=get_total_filters("sentiment"),
            indie_consumers=get_total_filters("year"),
            year_pre_amount=get_total_filters("genre"),
            year_consumers=1, # TODO change this when accumulator is configured
            sentiment_pre_amount=get_total_filters("genre"),
            indie_positive_consumers=1, # TODO change this when accumulator is configured
            shooter_negative_for_query_5_consumers=1, # TODO change this when accumulator is configured
            shooter_negative_for_language_consumers=get_total_filters("language"),
            language_pre_amount=get_total_filters("sentiment"),
            language_consumers=1, # TODO change this when accumulator is configured,
            platform_pre_amount=1,
            platform_consumers=1,
        )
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
    base += BASE_QUERY_1.format(pre=sum(int(services["filter"][x]["subfilters"]["platform"]) for x in services["filter"] if x != "amount"))
    base += BASE_QUERY_3.format(pre=sum(int(services["filter"][x]["subfilters"]["sentiment"]) for x in services["filter"] if x != "amount"))
    base += BASE_QUERY_5.format(pre=sum(int(services["filter"][x]["subfilters"]["sentiment"]) for x in services["filter"] if x != "amount"))
    return base

if __name__ == "__main__":
    config_path = sys.argv[1]
    output_path = sys.argv[2]
    config = load_yaml(config_path)
    result = generate_docker_compose(config)
    with open(output_path, "w") as file:
        file.write(result)
