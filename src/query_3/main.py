"""Main module for joiner package."""
import logging

from src.mom.mom_exchange import ExchangeType, SuscriberExchange
from src.mom.mom_queue import MOMQueue
from config import Query2Config
from run import Top5ReviewsAccumulator

def main():
    """Main function"""
    config = Query2Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_queue = MOMQueue("indie_positive_queue")
    output_mom = MOMQueue(config.output_queue)
    Top5ReviewsAccumulator(
        # input_exchange,
        input_queue,
        output_mom,
    )()

if __name__ == "__main__":
    main()