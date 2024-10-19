"""Main module for query 5 package."""
import logging
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from config import Query5Config
from query import PercentileReviewsAccumulator

def main():
    """Main function"""
    config = Query5Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_queue = SuscriberExchange(
        "output_sentiment",
        routing_keys=[f"shooter_negative_for_query_5.{config.node_id}"],
        queue_name=f"Query5_{config.node_id}",
    )

    output_queue = PublisherExchange(
        config.output_queue,
        sharding_fn=lambda x: json.loads(x)["petition_id"],
    )
    PercentileReviewsAccumulator(
        input_queue,
        output_queue,
        target_percentile=config.target_percentile,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()
