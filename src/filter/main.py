"""Main module for joiner package."""
import logging
from utils.config import FilterConfig
from utils.parser import FilterArgumentParser
from filter_manager import FilterManager

def main():
    """Main function"""
    config = FilterConfig('config.ini')
    logging.basicConfig(level=config.logging_level)
    parser = FilterArgumentParser()
    args = parser.parse_args()
    print(args)
    manager = FilterManager(config, args)
    manager.setup_filters()
    manager.start_filters()
    manager.run()

if __name__ == "__main__":
    main()