import logging
from config import SentimentConfig
from node.node import Node
from sentiment_filter import SentimentFilter


def main():
    config = SentimentConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        SentimentFilter,
        config,
        config.pre_amount
    ).run()

if __name__ == "__main__":
    main()
