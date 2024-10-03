"""Main module for joiner package."""
from src.joiner.storage import GameStorage
from src.joiner.cli import JoinerArgumentParser
from src.mom.mom_queue import MOMQueue
from src.joiner.joiner import Joiner

def main():
    """Main function"""
    parser = JoinerArgumentParser()
    args = parser.parse_args()
    input_mom = MOMQueue(args.input_queue)
    output_mom = MOMQueue(args.output_queue)
    storage = GameStorage(args.data_dir)
    Joiner(
        input_mom,
        output_mom,
        storage,
    ).run()

if __name__ == "__main__":
    main()
