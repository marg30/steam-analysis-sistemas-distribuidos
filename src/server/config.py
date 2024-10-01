from common.config import BaseConfig

PORT_KEY="PORT"
LISTEN_BACKLOG_KEY="LISTEN_BACKLOG"
LOGGING_LEVEL_KEY="LOGGING_LEVEL"

class ServerConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.port = int(self.read(PORT_KEY))
        self.listen_backlog = int(self.read(LISTEN_BACKLOG_KEY))
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
