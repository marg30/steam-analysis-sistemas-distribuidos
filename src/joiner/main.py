"""Main module for joiner package."""
from src.joiner.storage import GameStorage
from src.joiner.models import GameInfo, Review, JoinedData, BaseData
from src.joiner.cli import JoinerArgumentParser
from src.mom.mom_queue import MOMQueue

def process_data(model: BaseData, storage: GameStorage, output_mom: MOMQueue):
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
    mom = MOMQueue(args.input_queue)
    output_mom = MOMQueue(args.output_queue)
    storage = GameStorage(args.data_dir)
    while True:
        with mom.next() as model:
            if model is None:
                print("No more data to process.")
                break
            process_data(model, storage, output_mom)

    mom.close()
    output_mom.close()

if __name__ == "__main__":
    main()
