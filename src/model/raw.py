GAME_COLUMNS_INDEXES = [1, 2, 3, 17, 18, 19, 23, 24, 29, 36]
REVIEW_COLUMNS_INDEXES = [0, 2, 3]

def no_empty_indexes(data, indexes):
    return all([data[cidx] != "" for cidx in indexes])

def valid_game(game_data: list):
    if not len(game_data):
        return False
    return no_empty_indexes(game_data, GAME_COLUMNS_INDEXES)

def valid_review(review_data: list):
    if not len(review_data):
        return False
    return no_empty_indexes(review_data, REVIEW_COLUMNS_INDEXES)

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
