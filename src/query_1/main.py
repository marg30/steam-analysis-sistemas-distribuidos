"""Main module for joiner package."""
import logging

from mom.mom_exchange import ExchangeType, SuscriberExchange
from mom.mom_queue import MOMQueue
from config import Query1Config
from run import Run

def main():
    """Main function"""
    config = Query1Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    # input_exchange = SuscriberExchange(
    #     "platform_output_queue",
    #     exchange_type=ExchangeType.DIRECT
    # )
    input_queue = MOMQueue("platform_output_queue")
    output_mom = MOMQueue(config.output_queue)
    Run(
        # input_exchange,
        input_queue,
        output_mom,
    )()

if __name__ == "__main__":
    main()
