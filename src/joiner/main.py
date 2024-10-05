"""Main module for joiner package."""
import logging
from src.joiner.storage import GameStorage
from src.joiner.utils.cli import JoinerArgumentParser
from src.joiner.utils.config import JoinerConfig
from src.mom.mom_queue import MOMQueue
from src.mom.mom_exchange import SuscriberExchange
from src.joiner.joiner import Joiner

def main():
    """Main function"""
    config = JoinerConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    parser = JoinerArgumentParser()
    args = parser.parse_args()
    input_exchange = SuscriberExchange(
        "joiner_exchange",
        routing_keys=["1"] # TODO: replace this with config
    )
    #input_mom = MOMQueue(args.input_queue)
    output_mom = MOMQueue(args.output_queue)
    storage = GameStorage(args.data_dir)
    Joiner(
        input_exchange,
        output_mom,
        storage,
        max_workers=config.max_workers
    ).run()

if __name__ == "__main__":
    main()
