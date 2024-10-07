from common.config import BaseConfig
LOGGING_LEVEL_KEY="LOGGING_LEVEL"
NODE_ID="NODE_ID"
INDIE_SHOOTER_CONSUMERS="INDIE_SHOOTER_CONSUMERS"
INDIE_CONSUMERS="INDIE_CONSUMERS"
YEAR_CONSUMERS="YEAR_CONSUMERS"
INDIE_POSITIVE_CONSUMERS="INDIE_POSITIVE_CONSUMERS"
SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS="SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS"
SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS="SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS"
LANGUAGE_CONSUMERS="LANGUAGE_CONSUMERS"

class FilterConfig(BaseConfig):
    """Class to read the filter configuration dynamically"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.node_id = int(self.read(NODE_ID))
        self.indie_shooter_consumers = int(self.read(INDIE_SHOOTER_CONSUMERS))
        self.indie_consumers = int(self.read(INDIE_CONSUMERS))
        self.year_consumers = int(self.read(YEAR_CONSUMERS))
        self.indie_positive_consumers = int(self.read(INDIE_POSITIVE_CONSUMERS))
        self.shooter_negative_for_query_5_consumers = int(self.read(SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS))
        self.shooter_negative_for_language_consumers = int(self.read(SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS))
        self.language_consumers = int(self.read(LANGUAGE_CONSUMERS))

    def get_filter_count(self, filter_name):
        """Retrieve the number of processes for a given filter"""
        key = f"{filter_name.upper()}_FILTER_COUNT"
        return int(self.read(key))
