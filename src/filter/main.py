"""Main module for joiner package."""
import logging
from utils.config import FilterConfig
from filter_manager import FilterManager

def main():
    """Main function"""
    config = FilterConfig('config.ini')
    logging.basicConfig(level=config.logging_level)
    manager = FilterManager(config)
    manager.setup_filters()
    manager.start_filters()
    manager.run()

if __name__ == "__main__":
    main()