import logging
from config import PlatformConfig
from platform_filter import PlatformFilter
from node.node import Node


def main():
    config = PlatformConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        PlatformFilter,
        config,
        config.pre_amount
    ).run()


if __name__ == "__main__":
    main()
