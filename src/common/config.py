from abc import ABC
from configparser import ConfigParser
import os

class BaseConfig(ABC):

    def __init__(self, config_fname):
        self.config = ConfigParser(os.environ)
        self.config.read(config_fname)

    def read(self, key, fail_on_missing=True):
        try:
            return os.getenv(key, self.config["DEFAULT"][key])
        except KeyError:
            if fail_on_missing:
                raise KeyError(f"Missing key {key}")
            return None