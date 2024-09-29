"""Main module for joiner package."""
from pathlib import Path
from mom import MOM
from storage import GameStorage
from models import GameInfo, Review, JoinedData, BaseData
from cli import JoinerArgumentParser

DATA_PATH = Path("data")

def process_data(model: BaseData, storage: GameStorage, output_mom: MOM):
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

def main():
    """Main function"""
    parser = JoinerArgumentParser()
    args = parser.parse_args()
    print(args)
    mom = MOM(args.input_queue)
    output_mom = MOM(args.output_queue)
    storage = GameStorage(args.data_dir)
    while True:
        with mom.next() as model:
            if model is None:
                break
            process_data(model, storage, output_mom)

    mom.close()
    output_mom.close()

if __name__ == "__main__":
    main()
