from common.config import BaseConfig

LOGGING_LEVEL_KEY="LOGGING_LEVEL"
POST_AMOUNT_KEY="POST_AMOUNT"
PRE_AMOUNT_KEY="PRE_AMOUNT"
NODE_ID_KEY="NODE_ID"
ACCUMULATOR_TYPE_KEY="ACCUMULATOR_TYPE"
NODE_NAME_KEY = "NODE_NAME"

class AccumulatorConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.post_amount = int(self.read(POST_AMOUNT_KEY))
        self.pre_amount = int(self.read(PRE_AMOUNT_KEY))
        self.node_id = int(self.read(NODE_ID_KEY))
        self.accumulator_type = self.read(ACCUMULATOR_TYPE_KEY)
        self.node_name = self.read(NODE_NAME_KEY)
