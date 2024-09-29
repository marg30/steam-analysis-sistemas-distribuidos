"""Main module for joiner package."""
from pathlib import Path
from mom import MOM
from storage import GameStorage
from models import GameInfo, Review, JoinedData, BaseData

DATA_PATH = Path("data")

def process_data(model: BaseData, output_mom: MOM):
    """Process the data received from the MOM"""
    if isinstance(model, GameInfo):
        storage.save(model)
    if isinstance(model, Review):
        try:
            game_info = storage.get_from_review(model)
            print(game_info)
            joined_data = JoinedData(game_info, model)
            output_mom.send(joined_data)
        except ValueError as err:
            print(err)

if __name__ == "__main__":
    mom = MOM('games_and_reviews')
    output_mom = MOM('output')
    storage = GameStorage(DATA_PATH)
    while True:
        with mom.next() as model:
            if model is None:
                break
            process_data(model, output_mom)

    mom.close()
    output_mom.close()
