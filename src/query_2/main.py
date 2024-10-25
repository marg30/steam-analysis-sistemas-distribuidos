import logging

from config import Query2Config
from run import Top10PlaytimeQuery

def main():
    """Main function"""
    config = Query2Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    Top10PlaytimeQuery(config)()

if __name__ == "__main__":
    main()