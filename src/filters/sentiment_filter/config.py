from common.config import BaseConfig

LOGGING_LEVEL_KEY = "LOGGING_LEVEL"
NODE_ID = "NODE_ID"
PRE_AMOUNT = "PRE_AMOUNT"
INDIE_POSITIVE_CONSUMERS = "INDIE_POSITIVE_CONSUMERS"
SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS = (
    "SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS"
)
SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS = (
    "SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS"
)
NODE_NAME_KEY = "NODE_NAME"

class SentimentConfig(BaseConfig):
    """Class to read the filter configuration dynamically"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.node_id = int(self.read(NODE_ID))
        self.node_name = self.read(NODE_NAME_KEY)
        self.pre_amount = int(self.read(PRE_AMOUNT))
        self.indie_positive_consumers = int(
            self.read(INDIE_POSITIVE_CONSUMERS)
        )
        self.shooter_negative_for_query_5_consumers = int(
            self.read(SHOOTER_NEGATIVE_FOR_QUERY_5_CONSUMERS)
        )
        self.shooter_negative_for_language_consumers = int(
            self.read(SHOOTER_NEGATIVE_FOR_LANGUAGE_CONSUMERS)
        )
