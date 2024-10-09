from common.config import BaseConfig
LOGGING_LEVEL_KEY="LOGGING_LEVEL"
NODE_ID="NODE_ID"
GENRE_PRE_AMOUNT="GENRE_PRE_AMOUNT"
INDIE_SHOOTER_CONSUMERS="INDIE_SHOOTER_CONSUMERS"
INDIE_CONSUMERS="INDIE_CONSUMERS"
YEAR_PRE_AMOUNT="YEAR_PRE_AMOUNT"
YEAR_CONSUMERS="YEAR_CONSUMERS"
SENTIMENT_PRE_AMOUNT="SENTIMENT_PRE_AMOUNT"
INDIE_POSITIVE_CONSUMERS="INDIE_POSITIVE_CONSUMERS"
SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS="SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS"
SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS="SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS"
LANGUAGE_PRE_AMOUNT="LANGUAGE_PRE_AMOUNT"
LANGUAGE_CONSUMERS="LANGUAGE_CONSUMERS"
PLATFORM_PRE_AMOUNT="PLATFORM_PRE_AMOUNT"
PLATFORM_CONSUMERS="PLATFORM_CONSUMERS"

class FilterConfig(BaseConfig):
    """Class to read the filter configuration dynamically"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.node_id = int(self.read(NODE_ID))
        self.genre_pre_amount = int(self.read(GENRE_PRE_AMOUNT))
        self.indie_shooter_consumers = int(self.read(INDIE_SHOOTER_CONSUMERS))
        self.indie_consumers = int(self.read(INDIE_CONSUMERS))
        self.year_pre_amount = int(self.read(YEAR_PRE_AMOUNT))
        self.year_consumers = int(self.read(YEAR_CONSUMERS))
        self.sentiment_pre_amount = int(self.read(SENTIMENT_PRE_AMOUNT))
        self.indie_positive_consumers = int(self.read(INDIE_POSITIVE_CONSUMERS))
        self.shooter_negative_for_query_5_consumers = int(self.read(SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS))
        self.shooter_negative_for_language_consumers = int(self.read(SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS))
        self.language_pre_amount = int(self.read(LANGUAGE_PRE_AMOUNT))
        self.language_consumers = int(self.read(LANGUAGE_CONSUMERS))
        self.platform_pre_amount = int(self.read(PLATFORM_PRE_AMOUNT))
        self.platform_consumers = int(self.read(PLATFORM_CONSUMERS))

    def get_filter_count(self, filter_name):
        """Retrieve the number of processes for a given filter"""
        key = f"{filter_name.upper()}_FILTER_COUNT"
        return int(self.read(key))
