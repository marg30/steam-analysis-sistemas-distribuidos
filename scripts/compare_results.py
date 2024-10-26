import argparse
import json

QUERIES_NAMES=[
    'Query1 - Platforms',
    'Query2 - Top 10 Playtime',
    'Query3 - Top 5 Positive Indie Games',
    'Query4 - Negative Shooters in English',
    'Query5 - Negative Shooters 90 Percentile',
]

def print_result(query_name, result):
    result_str = "\033[32mOKAY\033[0m" if result else"\033[31mFAILED\033[0m"
    print(f"[Query] {query_name}: {result_str}")

def open_json(fname):
    with open(fname) as f:
        json_dict = json.load(f)
    return json_dict

def compare(
    sequential_run_results_fname,
    results_fname,
):
    sequential_results = open_json(sequential_run_results_fname)
    results_fname = open_json(results_fname)

    print_result(
        QUERIES_NAMES[0],
        sequential_results[QUERIES_NAMES[0]] == sorted(results_fname[QUERIES_NAMES[0]].values())
    )
    for query_name in QUERIES_NAMES[1:]:
        is_equal = sorted(sequential_results[query_name]) == sorted(results_fname[query_name])
        print_result(query_name, is_equal)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process games and reviews files and output results to JSON.")
    parser.add_argument("sequential_results_file", help="Path to the sequential results file")
    parser.add_argument("results_file", help="Path to the results file")
    args = parser.parse_args()
    # Call the processing function with provided arguments
    compare(args.sequential_results_file, args.results_file)
