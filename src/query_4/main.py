"""Main module for query 5 package."""
import logging
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from config import Query4Config
from query import EnglishNegativeReviewsAccumulator

def main():
    """Main function"""
    config = Query4Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_queue = SuscriberExchange(
        "output_language",
        routing_keys=[f"language.{config.node_id}"],
        queue_name=f"Query4_{config.node_id}",
    )

    output_queue = PublisherExchange(
        config.output_queue,
        sharding_fn=lambda x: json.loads(x)["petition_id"],
    )
    EnglishNegativeReviewsAccumulator(
        input_queue,
        output_queue,
        target_amount=config.target_amount,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()
