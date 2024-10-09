"""Module that contains the StorageKey class"""
from typing import List
from dataclasses import dataclass, field

@dataclass
class StorageKeys:
    """Class to represent a key to be used in the storage"""
    keys: List[str] = field(default_factory=list)

    @property
    def parents(self) -> List[str]:
        """Returns the parent keys"""
        return self.keys[:-1]

    def __str__(self) -> str:
        return "/".join(self.keys)
