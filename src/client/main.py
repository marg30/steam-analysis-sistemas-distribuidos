#!/usr/bin/env python3

from config import ClientConfig
from client import Client
import logging

def main():
    config = ClientConfig("config.ini")
    logging.basicConfig(
        format='%(asctime)s %(levelname)-8s %(message)s',
        level=config.logging_level,
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    server = Client(config)
    server.run()

if __name__ == "__main__":
    main()
