"""Module to store and retrieve GameInfo objects"""
from dataclasses import asdict, dataclass
import json
from pathlib import Path
from common.storage import Storage, Storageable
from common.storage.key import StorageKeys

@dataclass
class Platforms(Storageable):
    windows: int = 0
    mac: int = 0
    linux: int = 0
    last_modified_by: str = None
    previous_modified_by: str = None

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "Platforms":
        if not data:
            return Platforms()
        return Platforms(**json.loads(data.decode()))
    
    def bump(self, platforms_dict) -> "Platforms":
        platforms = self.dict()
        for key in platforms_dict.keys():
            platforms[key] = platforms.get(key, 0) + platforms_dict[key]
        return Platforms(**platforms)

    def decrease(self, platforms_dict) -> "Platforms":
        platforms = self.dict()
        for key in platforms_dict.keys():
            platforms[key] = platforms.get(key, 0) - platforms_dict[key]
        return Platforms(**platforms)


class PlatformsStorageKeys(StorageKeys):
    """Class to represent the keys of the PlatformsStorage"""

    @classmethod
    def from_petition_id(cls, petition_id):
        """Creates a PlatformsStorageKeys object for a petition_id"""
        return cls(["platforms", str(petition_id)])

class PlatformsStorage(Storage):
    """Object to store and retrieve GameInfo objects"""

    def __init__(self, storage_path: Path):
        super().__init__(storage_path, Platforms.from_bytes)

    def get_platforms(self, petition_id) -> Platforms:
        return self.get(PlatformsStorageKeys.from_petition_id(petition_id))

    def bump_platforms(self, petition_id, platforms_dicts, last_modified_by) -> Platforms:
        platforms: Platforms = self.get_platforms(petition_id)
        updated_platforms = platforms.bump(platforms_dicts)
        updated_platforms.previous_modified_by = platforms.last_modified_by
        updated_platforms.last_modified_by = last_modified_by
        super().save(PlatformsStorageKeys.from_petition_id(petition_id), updated_platforms)
        return updated_platforms

    def decrease_platforms(self, petition_id, platforms_dicts) -> Platforms:
        platforms: Platforms = self.get_platforms(petition_id)
        updated_platforms = platforms.decrease(platforms_dicts)
        updated_platforms.last_modified_by = platforms.previous_modified_by
        updated_platforms.previous_modified_by = None
        super().save(PlatformsStorageKeys.from_petition_id(petition_id), updated_platforms)
        return updated_platforms

    def clear(self, petition_id):
        super().delete(PlatformsStorageKeys.from_petition_id(petition_id))
