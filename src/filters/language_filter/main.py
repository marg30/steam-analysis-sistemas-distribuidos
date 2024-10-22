import logging
from config import LanguageConfig
from language_filter import LanguageFilter

def main():
    config = LanguageConfig('config.ini')
    logging.basicConfig(level=config.logging_level)
    language_filter = LanguageFilter(config, config.pre_amount)
    language_filter.start()
    

if __name__ == "__main__":
    main()
