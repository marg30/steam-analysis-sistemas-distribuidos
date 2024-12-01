#!/usr/bin/env python3

import logging

from config import ServerConfig
from node.node import Node
from server import Server

def main():
    config = ServerConfig("config.ini")
    logging.basicConfig(
        format='%(asctime)s %(levelname)-8s %(message)s',
        level=config.logging_level,
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    pika_logger = logging.getLogger("pika")
    pika_logger.setLevel(logging.ERROR)
    Node(
        config.node_name,
        Server,
        config=config
    ).run()

if __name__ == "__main__":
    main()
