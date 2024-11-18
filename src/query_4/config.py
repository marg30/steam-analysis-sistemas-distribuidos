from common.config import BaseConfig

LOGGING_LEVEL_KEY="LOGGING_LEVEL"
OUTPUT_QUEUE_KEY="OUTPUT_QUEUE"
TARGET_AMOUNT_KEY="TARGET_AMOUNT"
PRE_AMOUNT_KEY="PRE_AMOUNT"
NODE_ID_KEY="NODE_ID"
NODE_NAME_KEY="NODE_NAME"

class Query4Config(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.output_queue = self.read(OUTPUT_QUEUE_KEY)
        self.target_amount = float(self.read(TARGET_AMOUNT_KEY))
        self.pre_amount = int(self.read(PRE_AMOUNT_KEY))
        self.node_id = int(self.read(NODE_ID_KEY))
        self.node_name = self.read(NODE_NAME_KEY)
