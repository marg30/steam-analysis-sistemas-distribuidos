import logging
from config import YearConfig
from node.node import Node
from year_filter import YearFilter


def main():
    config = YearConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        YearFilter,
        config,
        config.pre_amount
    ).run()

if __name__ == "__main__":
    main()
