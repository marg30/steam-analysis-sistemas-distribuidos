def joiner_game(game_data: list):
    return {
        "app_id": int(game_data[0]),
        "name": game_data[1],
        "release_date": game_data[2],
        "average_playtime": int(game_data[29]),
        "genres": game_data[36].split(','),
    }

def platform_game(game_data: list):
    return dict(zip(["windows", "mac", "linux"], game_data[17:20]))

def genre_game(game_data: list):
    return {
        "app_id": int(game_data[0]),
        "name": game_data[1],
        "release_date": game_data[2],
        "average_playtime": int(game_data[29]),
        "genres": game_data[36].split(','),
    }

def joiner_review(review_data: list):
    return {
        "app_id": int(review_data[0]),
        "name": review_data[1],
        "review_text": review_data[2],
        "score": int(review_data[3]),
    }
