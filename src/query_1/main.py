import logging

from config import Query1Config
from run import Run
from node.node import Node

def main():
    """Main function"""
    config = Query1Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        Run,
        config=config
    ).run()

if __name__ == "__main__":
    main()
