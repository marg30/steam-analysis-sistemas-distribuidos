"""Main module for joiner package."""
import logging
from src.joiner.utils.cli import JoinerArgumentParser
from src.joiner.utils.config import JoinerConfig
from src.joiner.joiner import Joiner
from src.node.node import Node

def main():
    """Main function"""
    config = JoinerConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    parser = JoinerArgumentParser()
    args = parser.parse_args()
    Node(
        config.node_name,
        Joiner,
        config.node_id,
        args.routing_key,
        args.output_queue,
        args.data_dir,
        int(args.pre_amount),
        int(args.post_amount),
    ).run()

if __name__ == "__main__":
    main()
