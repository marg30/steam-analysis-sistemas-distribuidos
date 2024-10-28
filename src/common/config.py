from abc import ABC
from configparser import ConfigParser
import os

TRUE_VALUES = {"true", "1", "yes", "y", "t"}

class BaseConfig(ABC):

    def __init__(self, config_fname):
        self.config = ConfigParser(os.environ)
        self.config.read(config_fname)

    def read_boolean(self, key, fail_on_missing=True):
        str_bool = (self.read(key, fail_on_missing) or "false").lower()
        return str_bool in TRUE_VALUES

    def read(self, key, fail_on_missing=True):
        try:
            return os.getenv(key, self.config["DEFAULT"][key])
        except KeyError:
            if fail_on_missing:
                raise KeyError(f"Missing key {key}")
            return None