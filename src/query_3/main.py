"""Main module for joiner package."""
import logging
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from config import Query3Config
from query import TopReviewsAccumulator

def main():
    """Main function"""
    config = Query3Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_source = SuscriberExchange(
        "output_sentiment",
        routing_keys=[f"indie_positive.{config.node_id}"],
        queue_name=f"indie_positive_{config.node_id}",
    )
    output_mom = PublisherExchange(
        config.output_queue,
        sharding_fn=lambda x: json.loads(x)["petition_id"],
    )
    TopReviewsAccumulator(
        # input_exchange,
        input_source,
        output_mom,
        top_number=config.top_number,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()