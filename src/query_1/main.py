"""Main module for joiner package."""
import logging

from config import Query1Config
from run import Run

def main():
    """Main function"""
    config = Query1Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    Run(config)()

if __name__ == "__main__":
    main()
