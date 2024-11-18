import logging

from config import Query2Config
from run import Top10PlaytimeQuery
from node.node import Node

def main():
    """Main function"""
    config = Query2Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        Top10PlaytimeQuery,
        config=config
    ).run()

if __name__ == "__main__":
    main()