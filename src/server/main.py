#!/usr/bin/env python3

from config import ServerConfig
from server import Server
import logging

def main():
    config = ServerConfig("config.ini")
    logging.basicConfig(
        format='%(asctime)s %(levelname)-8s %(message)s',
        level=config.logging_level,
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    server = Server(config)
    server.run()

if __name__ == "__main__":
    main()
