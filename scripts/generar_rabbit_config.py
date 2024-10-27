import sys
import json

def create_queue(name):
    return {"name":name,"vhost":"/","durable":True,"auto_delete":False,"arguments":{}}

def create_exchange(name):
    return {"name":name,"vhost":"/","type":"topic","durable":True,"auto_delete":False,"internal":False,"arguments":{}}

def create_binding(exchange, queue, routing_key):
    return {"source":exchange,"vhost":"/","destination":queue,"destination_type":"queue","routing_key":routing_key}

def count_filter_amount(system_config, filter_name):
    return system_config["services_config"]["filter"][filter_name]["amount"]

def generate_rabbit_config(base_config, system_config):
    exchanges = []
    queues = []
    bindings = []
    # Joiner
    joiner_amount = system_config["services_config"]["joiner"]["amount"]
    exchanges.append(create_exchange("joiner_exchange"))
    for i in range(joiner_amount):
        queues.append(create_queue(f"joiner_{i+1}"))
        bindings.append(create_binding("joiner_exchange", f"joiner_{i+1}", f"{i+1}"))
        bindings.append(create_binding("joiner_exchange", f"joiner_{i+1}", "games"))

    # Genre Filter
    genre_amount = count_filter_amount(system_config, "genre")
    exchanges.append(create_exchange("genre_filter"))
    for i in range(genre_amount):
        queues.append(create_queue(f"GenreFilter_{i+1}"))
        bindings.append(create_binding("genre_filter", f"GenreFilter_{i+1}", f"genre.{i+1}"))

    # Year Filter
    exchanges.append(create_exchange("output_genre"))
    year_amount = count_filter_amount(system_config, "year")
    for i in range(year_amount):
        queues.append(create_queue(f"YearFilter_{i+1}"))
        bindings.append(create_binding("output_genre", f"YearFilter_{i+1}", f"indie.{i+1}"))

    # Platform Filter
    exchanges.append(create_exchange("platform_filter"))
    platform_amount = count_filter_amount(system_config, "platform")
    for i in range(platform_amount):
        queues.append(create_queue(f"PlatformFilter_{i+1}"))
        bindings.append(create_binding("platform_filter", f"PlatformFilter_{i+1}", f"games.{i+1}"))

    # Sentiment Filter
    # Output genre is already created
    sentiment_amount = count_filter_amount(system_config, "sentiment")
    for i in range(sentiment_amount):
        queues.append(create_queue(f"SentimentFilter_{i+1}"))
        bindings.append(create_binding("sentiment_filter", f"SentimentFilter_{i+1}", f"indie_shooter.{i+1}"))

    # Language Filter
    exchanges.append(create_exchange("output_sentiment"))
    language_amount = count_filter_amount(system_config, "language")
    for i in range(language_amount):
        queues.append(create_queue(f"LanguageFilter_{i+1}"))
        bindings.append(create_binding("output_sentiment", f"LanguageFilter_{i+1}", f"shooter_negative_for_language.{i+1}"))

    # Query 2 Accumulator
    exchanges.append(create_exchange("output_year"))
    accumulator_query2_amount = system_config["services_config"]["accumulator"]["query2"]["amount"]
    for i in range(accumulator_query2_amount):
        queues.append(create_queue(f"Query2Accumulator_{i+1}"))
        bindings.append(create_binding("output_year", f"Query2Accumulator_{i+1}", f"year.{i+1}"))

    # Query 3 Accumulator
    exchanges.append(create_exchange("output_sentiment_non_uniform"))
    accumulator_query3_amount = system_config["services_config"]["accumulator"]["query3"]["amount"]
    for i in range(accumulator_query3_amount):
        queues.append(create_queue(f"Query3Accumulator_{i+1}"))
        bindings.append(create_binding("output_sentiment_non_uniform", f"Query3Accumulator_{i+1}", f"indie_positive.{i+1}"))

    # Query 5 Accumulator
    # Output sentiment non uniform is already created
    accumulator_query5_amount = system_config["services_config"]["accumulator"]["query5"]["amount"]
    for i in range(accumulator_query5_amount):
        queues.append(create_queue(f"Query5Accumulator_{i+1}"))
        bindings.append(create_binding("output_sentiment_non_uniform", f"Query5Accumulator_{i+1}", f"shooter_negative_for_query_5.{i+1}"))

    # Query 1
    exchanges.append(create_exchange("output_platform"))
    query1_amount = system_config["services_config"]["query1"]["amount"]
    for i in range(query1_amount):
        queues.append(create_queue(f"Query1_{i+1}"))
        bindings.append(create_binding("output_platform", f"Query1_{i+1}", f"platform.{i+1}"))

    # Query 2
    exchanges.append(create_exchange("query_2_input"))
    query2_amount = system_config["services_config"]["query2"]["amount"]
    for i in range(query2_amount):
        queues.append(create_queue(f"Query2_{i+1}"))
        bindings.append(create_binding("query_2_input", f"Query2_{i+1}", f"{i+1}"))

    # Query 3
    exchanges.append(create_exchange("query_3_input"))
    query3_amount = system_config["services_config"]["query3"]["amount"]
    for i in range(query3_amount):
        queues.append(create_queue(f"Query3_{i+1}"))
        bindings.append(create_binding("query_3_input", f"Query3_{i+1}", f"{i+1}"))

    # Query 4
    exchanges.append(create_exchange("output_language"))
    query4_amount = system_config["services_config"]["query4"]["amount"]
    for i in range(query4_amount):
        queues.append(create_queue(f"Query4_{i+1}"))
        bindings.append(create_binding("output_language", f"Query4_{i+1}", f"language.{i+1}"))

    # Query 5
    exchanges.append(create_exchange("query_5_input"))
    query5_amount =system_config["services_config"]["query5"]["amount"]
    for i in range(query5_amount):
        queues.append(create_queue(f"Query5_{i+1}"))
        bindings.append(create_binding("query_5_input", f"Query5_{i+1}", f"{i+1}"))

    base_config["exchanges"] = exchanges
    base_config["queues"] = queues
    base_config["bindings"] = bindings

    return base_config

if __name__ == "__main__":
    base_config_file_path = sys.argv[1]
    system_config_file_path = sys.argv[2]
    output_file_path = sys.argv[3]
    with open(base_config_file_path, "r") as base_config_file:
        base_config = json.load(base_config_file)

    with open(system_config_file_path, "r") as system_config_file:
        system_config = json.load(system_config_file)

    rabbit_config = generate_rabbit_config(base_config, system_config)
    with open(output_file_path, "w") as output_file:
        json.dump(rabbit_config, output_file, indent=4)
