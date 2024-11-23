from enum import Enum
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from common.storage import Storageable
from common.storage.meta_data_storage import MetaDataStorage, MetaDataForPetition

@dataclass
class MetaDataQuery4ForPetition(MetaDataForPetition):
    """Data model to store meta data information for a petition."""
    sent_games: int = 0

@dataclass
class MetaDataQuery4(Storageable):
    """Data model to store meta data information."""
    petitions: dict = field(default_factory=dict)
    petition_finished: set = field(default_factory=set)
    msg_statuses: dict = field(default_factory=dict)

    dict = asdict

    def to_bytes(self) -> bytes:
        """Serialize the petitions dictionary to bytes."""
        serialized = {}
        serialized["petitions"] = {k: v.dict() for k, v in self.petitions.items()}
        serialized["petition_finished"] = list(self.petition_finished)
        return json.dumps(serialized).encode()
    
    @staticmethod
    def from_bytes(data: bytes) -> "MetaDataQuery4":
        """Create a MetaDataQuery4 object from bytes."""
        if not data:
            return MetaDataQuery4()
        data = json.loads(data.decode())
        petitions_data = data.pop("petitions")
        petitions = {
            k: MetaDataQuery4ForPetition(**v) for k, v in petitions_data.items()
        }

        return MetaDataQuery4(petitions=petitions, msg_statuses=data.get("msg_statuses", {}), petition_finished=set(data.get("petition_finished", [])))

class Query4MetaDataStorage(MetaDataStorage):
    """Object to store and retrieve MetaDataQuery4 data"""

    def __init__(self, storage_path: Path):
        super().__init__(storage_path)
        self.storage_file = storage_path / "meta_data_file"
        self.meta_data = self._load_all()

    def _load_all(self) -> MetaDataQuery4:
        """Load metadata from the storage file."""
        if not self.storage_file.exists() or self.storage_file.stat().st_size == 0:
            return MetaDataQuery4()
        try:
            with open(self.storage_file, "rb") as f:
                return MetaDataQuery4.from_bytes(f.read())
        except (json.JSONDecodeError, IOError) as e:
            return MetaDataQuery4()

    def add_petition_finished(self, petition_id):
        self.meta_data.petition_finished.add(petition_id)
        self._save_all()

    def clear_petition(self, petition_id):
        self.meta_data.petition_finished.remove(petition_id)
        super().clear_petition(petition_id)
    
    def get_finished_petitions(self):
        return self.meta_data.petition_finished
    
    def get_meta_data_for_petition(self, petition_id: int) -> MetaDataQuery4ForPetition:
        """Retrieve or create metadata for a given petition ID."""
        return self.meta_data.petitions.setdefault(petition_id, MetaDataQuery4ForPetition())

    def increase_sent_games(self, petition_id):
        self.update_meta_data(petition_id, sent_games=1)
