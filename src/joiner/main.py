"""Main module for joiner package."""
import logging
from utils.cli import JoinerArgumentParser
from utils.config import JoinerConfig
from joiner import Joiner
from node.node import Node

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
        "joiner_"+str(args.routing_key),
        args.output_queue,
        args.data_dir,
        int(args.pre_amount),
        int(args.post_amount),
    ).run()

if __name__ == "__main__":
    main()
