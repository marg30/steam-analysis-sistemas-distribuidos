from common.config import BaseConfig

PORT_KEY="PORT"
LISTEN_BACKLOG_KEY="LISTEN_BACKLOG"
LOGGING_LEVEL_KEY="LOGGING_LEVEL"
JOINERS_AMOUNT_KEY="JOINER_AMOUNT"
PLATFORM_AMOUNT_KEY="PLATFORM_AMOUNT"
GENRE_AMOUNT_KEY="GENRE_AMOUNT"
NODE_NAME_KEY="NODE_NAME"

class ServerConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.port = int(self.read(PORT_KEY))
        self.listen_backlog = int(self.read(LISTEN_BACKLOG_KEY))
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.joiners_amount = int(self.read(JOINERS_AMOUNT_KEY))
        self.platform_filter_amount = int(self.read(PLATFORM_AMOUNT_KEY))
        self.genre_filter_amount = int(self.read(GENRE_AMOUNT_KEY))
        self.node_name = self.read(NODE_NAME_KEY)
