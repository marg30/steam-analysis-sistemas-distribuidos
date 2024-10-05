"""Module containing logic and utils to build joiner related entities"""
from enum import Enum
from src.joiner.models import GameInfo, Review, End

class InputMessageTypes(Enum):
    """Enum with the different input message types"""
    GAME = 0
    REVIEW = 1
    END = 2

class ModelFactory:
    """Factory class to build models"""

    @staticmethod
    def build(data: list, petition_id: int, message_type: InputMessageTypes):
        """Builds a model from a data array"""
        instance = ModelFactory()
        return instance._model_builder(message_type)(data, petition_id)

    def _model_builder(self, message_type: InputMessageTypes):
        if message_type == InputMessageTypes.GAME:
            return self._game_builder
        if message_type == InputMessageTypes.REVIEW:
            return self._review_builder
        if message_type == InputMessageTypes.END:
            return lambda data, petition_id: End(petition_id)
        raise ValueError(f"Unknown message type: {message_type}")

    def _game_builder(self, data: list, petition_id: int):
        app_id = int(data[0])
        name = data[1]
        release_date = data[2]
        average_playtime = int(data[29])
        genres = data[36].split(',')
        platforms = []
        if data[17] == "TRUE":
            platforms.append("Windows")
        if data[18] == "TRUE":
            platforms.append("Mac")
        if data[19] == "TRUE":
            platforms.append("Linux")
        return GameInfo(
            petition_id=petition_id,
            app_id=app_id,
            name=name,
            release_date=release_date,
            genres=genres,
            average_playtime=average_playtime,
            platforms=platforms,
        )

    def _review_builder(self, data: list, petition_id: int):
        app_id = int(data[0])
        name = data[1]
        review_text = data[2]
        score = int(data[3])
        return Review(
            petition_id=petition_id,
            app_id=app_id,
            name=name,
            review_text=review_text,
            score=score,
        )
