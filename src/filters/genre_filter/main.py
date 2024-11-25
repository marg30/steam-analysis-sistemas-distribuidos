import logging
from config import GenreFilterConfig
from genre_filter import GenreFilter
from node.node import Node

def main():
    config = GenreFilterConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        GenreFilter,
        config,
        config.pre_amount
    ).run()

if __name__ == "__main__":
    main()
