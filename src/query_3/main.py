"""Main module for joiner package."""
import logging

from mom.mom_exchange import ExchangeType, SuscriberExchange
from mom.mom_queue import MOMQueue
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
    output_mom = MOMQueue(config.output_queue)
    TopReviewsAccumulator(
        # input_exchange,
        input_source,
        output_mom,
        top_number=config.top_number,
        pre_amount=config.pre_amount,
    )()

if __name__ == "__main__":
    main()