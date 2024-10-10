"""Main module for query 5 package."""
import logging

from mom.mom_exchange import SuscriberExchange
from mom.mom_queue import MOMQueue
from config import Query4Config
from query import EnglishNegativeReviewsAccumulator

def main():
    """Main function"""
    config = Query4Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_queue = SuscriberExchange(
        "output_language",
        routing_keys=[f"language.{config.node_id}"],
        queue_name=f"query4_{config.node_id}",
    )

    output_queue = MOMQueue(config.output_queue)
    EnglishNegativeReviewsAccumulator(
        input_queue,
        output_queue,
        target_amount=config.target_amount,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()
