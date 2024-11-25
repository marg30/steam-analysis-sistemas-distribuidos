"""Main module for Supervisor."""
import logging
from node.node import Node
from config import SupervisorConfig
from run import Run

def main():
    """Main function"""
    config = SupervisorConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        Run,
        config=config
    ).run()


if __name__ == "__main__":
    main()
