import argparse
import json

import numpy as np
import pandas as pd
import os
import langid
import time

def positive_score(score):
    return 1 if score > 0 else 0

def negative_score(score):
    return 1 if score < 0 else 0

# CPU INTENSIVE #############################
def detect_language(texto):
    language, _ = langid.classify(texto)
    return language
#############################################

def process_files(games_file, reviews_file, output_file="./sequential_output.csv"):
    print(f"[Sequential] running for files: {games_file}, {reviews_file}")
    start_time = time.time()
    games_df = pd.read_csv(games_file, header=None, skiprows=1)
    reviews_df = pd.read_csv(reviews_file)
    games_df_column_names = ['AppID', 'Name', 'Release date', 'Estimated owners', 'Peak CCU', 
                        'Required age', 'Price', 'Unknown', 'DiscountDLC count', 'About the game', 
                        'Supported languages', 'Full audio languages', 'Reviews', 'Header image', 
                        'Website', 'Support url', 'Support email', 'Windows', 'Mac', 
                        'Linux', 'Metacritic score', 'Metacritic url', 'User score', 
                        'Positive', 'Negative', 'Score rank', 'Achievements', 
                        'Recommendations', 'Notes', 'Average playtime forever', 
                        'Average playtime two weeks', 'Median playtime forever', 
                        'Median playtime two weeks', 'Developers', 'Publishers', 
                        'Categories', 'Genres', 'Tags', 'Screenshots', 'Movies']
    games_df.columns = games_df_column_names
    games_df_columns = ['AppID', 'Name', 'Windows', 'Mac', 'Linux', 'Genres', 'Release date', 'Average playtime forever', 'Positive', 'Negative']
    reviews_df_columns = ['app_id', 'review_text', 'review_score']
    games_df_cleaned = games_df.dropna(subset=games_df_columns)[games_df_columns].copy()
    reviews_df_cleaned = reviews_df.dropna(subset=reviews_df_columns)[reviews_df_columns].copy()
    games_df_cleaned["Genres"] = games_df_cleaned["Genres"].str.lower()
    reviews_df_cleaned['review_text'] = reviews_df_cleaned['review_text'].astype(str)
    windows_supported_games = games_df_cleaned[games_df_cleaned["Windows"] == True]
    linux_supported_games = games_df_cleaned[games_df_cleaned["Linux"] == True]
    mac_supported_games = games_df_cleaned[games_df_cleaned["Mac"] == True]
    games_indie = games_df_cleaned[games_df_cleaned["Genres"].str.contains("indie")]
    games_indie_2010_decade = games_indie[games_indie["Release date"].str.contains("201")]
    q2_result = games_indie_2010_decade.sort_values(by='Average playtime forever', ascending=False).head(10)
    q2_result[['Name', 'Average playtime forever']]
    games_indie_reduced = games_indie[["AppID", "Name"]]
    reviews_reduced_q3 = reviews_df_cleaned[["app_id", "review_score"]]
    games_indie_reviews = pd.merge(games_indie_reduced, reviews_reduced_q3, left_on='AppID', right_on='app_id', how='inner')
    games_indie_reviews['positive_score'] = games_indie_reviews['review_score'].apply(positive_score)
    q3_result = games_indie_reviews.groupby('Name')['positive_score'].sum().sort_values(ascending=False).head(5)
    games_action = games_df_cleaned[games_df_cleaned["Genres"].str.contains("action")]
    games_action_reduced = games_action[["AppID", "Name"]]
    games_action_reduced.shape
    reviews_q4 = reviews_df_cleaned.copy()
    reviews_q4["negative_score"] = reviews_q4["review_score"].apply(negative_score)
    reviews_q4_negatives = reviews_q4[reviews_q4["negative_score"] == 1].copy()
    reviews_count = reviews_q4_negatives.groupby('app_id').size().reset_index(name='count')
    reviews_count_more_than_5000 = reviews_count[reviews_count["count"] > 5000]
    games_action_with_5000_negative_reviews = pd.merge(games_action_reduced, reviews_count_more_than_5000, left_on='AppID', right_on="app_id", how='inner')
    games_action_with_5000_negative_reviews = games_action_with_5000_negative_reviews[["AppID", "Name"]]
    games_action_with_5000_negative_reviews.shape
    reviews_count_more_than_5000_with_text = pd.merge(reviews_q4, games_action_with_5000_negative_reviews, left_on='app_id', right_on="AppID", how='inner')
    reviews_count_more_than_5000_with_text = reviews_count_more_than_5000_with_text[["app_id", "review_text"]]
    reviews_count_more_than_5000_with_text["review_language"] = reviews_count_more_than_5000_with_text['review_text'].apply(detect_language)
    reviews_count_more_than_5000_with_text_english = reviews_count_more_than_5000_with_text[reviews_count_more_than_5000_with_text["review_language"] == "en"]
    q4_results_app_ids = reviews_count_more_than_5000_with_text_english.groupby('app_id').size().reset_index(name='count')
    q4_results_app_ids = q4_results_app_ids[q4_results_app_ids["count"] > 5000]
    q4_results_games_names = pd.merge(q4_results_app_ids, games_action_with_5000_negative_reviews, left_on='app_id', right_on="AppID", how='inner')["Name"]
    reviews_q5 = reviews_df_cleaned.copy()
    reviews_q5 = reviews_q5[["app_id", "review_score"]]
    reviews_q5["negative_score"] = reviews_q5["review_score"].apply(negative_score)
    reviews_q5_negative_score = reviews_q5[reviews_q5["negative_score"] == 1]
    reviews_q5_negative_score_action = pd.merge(reviews_q5_negative_score, games_action_reduced, left_on='app_id', right_on="AppID", how='inner')
    reviews_q5_negative_score_action_by_app_id = reviews_q5_negative_score_action.groupby('app_id').size().reset_index(name='count')
    percentil_90 = reviews_q5_negative_score_action_by_app_id['count'].quantile(0.90)
    q5_result = reviews_q5_negative_score_action_by_app_id[reviews_q5_negative_score_action_by_app_id['count'] >= percentil_90]
    q5_result_with_game_names = pd.merge(q5_result, games_action_reduced, left_on='app_id', right_on="AppID", how='inner')
    q5_result_with_game_names[["app_id", "Name"]]

    ___q1 = {
        "windows": windows_supported_games.shape[0],
        "mac":mac_supported_games.shape[0],
        "linux":linux_supported_games.shape[0]
    }
    ___q2 = sorted(list(q2_result[['Name', 'Average playtime forever']].Name))
    ___q3 = sorted(list(q3_result.head(10).index))
    ___q4 = sorted(list(q4_results_games_names))
    ___q5 = sorted(list(q5_result_with_game_names.Name))
    elapsed_time = time.time() - start_time
    ___output = {
        'Query1 - Platforms': sorted(___q1.values()),
        'Query2 - Top 10 Playtime': ___q2,
        'Query3 - Top 5 Positive Indie Games': ___q3,
        'Query4 - Negative Shooters in English': ___q4,
        'Query5 - Negative Shooters 90 Percentile': ___q5,
        'execution_time': elapsed_time,
    }
    with open(output_file, 'w') as f:
        json.dump(___output, f)
    print(f"[Sequential] saved results to: {output_file}")
    print(f"[Sequential] execution took: {elapsed_time}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process games and reviews files and output results to JSON.")
    parser.add_argument("games_file", help="Path to the games CSV file")
    parser.add_argument("reviews_file", help="Path to the reviews CSV file")
    parser.add_argument("output_file", help="Path to the output JSON file")
    args = parser.parse_args()
    # Call the processing function with provided arguments
    process_files(args.games_file, args.reviews_file, args.output_file)
