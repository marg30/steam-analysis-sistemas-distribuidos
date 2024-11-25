import logging
from config import LanguageConfig
from language_filter import LanguageFilter
from node.node import Node

def main():
    config = LanguageConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        LanguageFilter,
        config,
        config.pre_amount
    ).run()

if __name__ == "__main__":
    main()
