"""Main module for query 5 package."""
import logging

from mom.mom_exchange import SuscriberExchange
from mom.mom_queue import MOMQueue
from config import Query5Config
from query import PercentileReviewsAccumulator

def main():
    """Main function"""
    config = Query5Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_queue = SuscriberExchange(
        "output_sentiment",
        routing_keys=[f"shooter_negative_for_query_5.{config.node_id}"],
        queue_name=f"query5_{config.node_id}",
    )

    output_queue = MOMQueue(config.output_queue)
    PercentileReviewsAccumulator(
        input_queue,
        output_queue,
        target_percentile=config.target_percentile,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()
