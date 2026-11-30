"""Television chatbot logic.

A self-contained, rule-based chatbot that answers questions about
television shows, episodes, schedules, cast members, genres, and
recommendations. Ported from the "TV CHATBOT" notebook (sample data
from Step 3 and chatbot logic from Steps 5-8) so it runs inside a
Databricks App without Spark.
"""

import re

# Sample television data, matching the notebook's sample dataset.
tv_records = [
    {
        "show_id": 1,
        "show_title": "The Office",
        "genre": "Comedy",
        "cast": "Steve Carell, John Krasinski, Jenna Fischer",
        "episode_title": "Pilot",
        "season": 1,
        "episode_number": 1,
        "schedule": "Monday 20:00",
        "description": "A mockumentary about employees at a paper company."
    },
    {
        "show_id": 1,
        "show_title": "The Office",
        "genre": "Comedy",
        "cast": "Steve Carell, John Krasinski, Jenna Fischer",
        "episode_title": "Diversity Day",
        "season": 1,
        "episode_number": 2,
        "schedule": "Monday 20:00",
        "description": "The office participates in a diversity training session."
    },
    {
        "show_id": 2,
        "show_title": "Stranger Things",
        "genre": "Science Fiction, Drama",
        "cast": "Millie Bobby Brown, Finn Wolfhard, David Harbour",
        "episode_title": "The Vanishing of Will Byers",
        "season": 1,
        "episode_number": 1,
        "schedule": "Friday 21:00",
        "description": "A young boy disappears in a small town."
    },
    {
        "show_id": 2,
        "show_title": "Stranger Things",
        "genre": "Science Fiction, Drama",
        "cast": "Millie Bobby Brown, Finn Wolfhard, David Harbour",
        "episode_title": "The Weirdo on Maple Street",
        "season": 1,
        "episode_number": 2,
        "schedule": "Friday 21:00",
        "description": "A mysterious girl with unusual abilities appears."
    },
    {
        "show_id": 3,
        "show_title": "Planet Earth",
        "genre": "Documentary, Nature",
        "cast": "David Attenborough",
        "episode_title": "From Pole to Pole",
        "season": 1,
        "episode_number": 1,
        "schedule": "Sunday 18:00",
        "description": "Explore the world's diverse natural environments."
    },
    {
        "show_id": 4,
        "show_title": "Friends",
        "genre": "Comedy, Romance",
        "cast": "Jennifer Aniston, Courteney Cox, Lisa Kudrow",
        "episode_title": "The One Where Monica Gets a Roommate",
        "season": 1,
        "episode_number": 1,
        "schedule": "Tuesday 19:00",
        "description": "Six friends navigate life and relationships in New York."
    }
]


def normalize(text):
    return re.sub(r"[^a-z0-9 ]", " ", str(text).lower()).strip()


def get_show_names():
    return sorted({
        row["show_title"]
        for row in tv_records
        if row["show_title"]
    })


def find_show(query):
    query = normalize(query)

    # Prefer exact show-title matches.
    for title in get_show_names():
        if normalize(title) == query:
            return title

    # Otherwise, look for a title contained in the question.
    for title in get_show_names():
        if normalize(title) in query:
            return title

    return None


def get_show_records(title):
    return [
        row for row in tv_records
        if normalize(row["show_title"]) == normalize(title)
    ]


def search_records(query):
    query = normalize(query)

    matches = []

    for row in tv_records:
        searchable_text = normalize(" ".join(
            str(value) for value in row.values()
        ))

        if query in searchable_text:
            matches.append(row)

    return matches


def unique_values(records, column):
    return sorted({
        str(row[column])
        for row in records
        if row.get(column) not in ("", None)
    })


def detect_intent(message):
    text = normalize(message)

    if any(word in text for word in [
        "recommend", "suggest", "what should i watch",
        "something to watch"
    ]):
        return "recommendation"

    if any(word in text for word in [
        "schedule", "when is", "what time", "airing",
        "aired", "broadcast"
    ]):
        return "schedule"

    if any(word in text for word in [
        "cast", "actors", "actresses", "stars", "who plays"
    ]):
        return "cast"

    if any(word in text for word in [
        "genre", "type of show", "category"
    ]):
        return "genre"

    if any(word in text for word in [
        "episode", "episodes", "season"
    ]):
        return "episodes"

    if any(word in text for word in [
        "describe", "about", "tell me about",
        "what is", "what's", "information"
    ]):
        return "show_info"

    if any(word in text for word in [
        "hello", "hi", "hey", "good morning",
        "good afternoon", "good evening"
    ]):
        return "greeting"

    return "general"


def generate_response(message):
    intent = detect_intent(message)
    text = normalize(message)

    if intent == "greeting":
        return (
            "Hello! I am your TV chatbot. "
            "Ask me about shows, episodes, cast, schedules, "
            "genres, or recommendations."
        )

    # Recommendation requests can be based on a genre.
    if intent == "recommendation":
        genres = sorted({
            genre.strip()
            for row in tv_records
            for genre in row["genre"].split(",")
            if genre.strip()
        })

        selected_genre = next(
            (genre for genre in genres
             if normalize(genre) in text),
            None
        )

        if selected_genre:
            matches = [
                row for row in tv_records
                if normalize(selected_genre) in normalize(row["genre"])
            ]
        else:
            matches = tv_records

        titles = sorted({
            row["show_title"]
            for row in matches
            if row["show_title"]
        })

        if not titles:
            return "I couldn't find a recommendation in the available data."

        return "You could watch: " + ", ".join(titles[:5]) + "."

    # Find a show mentioned in the question.
    title = find_show(message)

    if title:
        records = get_show_records(title)
    else:
        records = []

    if intent == "schedule":
        if title and records:
            schedules = unique_values(records, "schedule")
            return f"{title} is scheduled for: {', '.join(schedules)}."

        return "Which show would you like the schedule for?"

    if intent == "cast":
        if title and records:
            cast = unique_values(records, "cast")
            return f"The cast of {title} includes: {', '.join(cast)}."

        return "Which show would you like the cast information for?"

    if intent == "episodes":
        if title and records:
            episodes = sorted(
                records,
                key=lambda row: (
                    str(row["season"]),
                    str(row["episode_number"])
                )
            )

            episode_list = [
                f"Season {row['season']}, Episode "
                f"{row['episode_number']}: {row['episode_title']}"
                for row in episodes
            ]

            return f"Episodes of {title}:\n" + "\n".join(episode_list)

        return "Which show would you like the episodes for?"

    if intent == "genre":
        if title and records:
            genres = unique_values(records, "genre")
            return f"{title} belongs to: {', '.join(genres)}."

        genres = sorted({
            genre.strip()
            for row in tv_records
            for genre in row["genre"].split(",")
            if genre.strip()
        })

        return "Available genres: " + ", ".join(genres) + "."

    if intent == "show_info":
        if title and records:
            description = records[0]["description"]
            genres = unique_values(records, "genre")

            return (
                f"{title} is a {', '.join(genres)} show. "
                f"{description}"
            )

        return "Which show would you like to know about?"

    # General retrieval fallback.
    matches = search_records(message)

    if matches:
        titles = sorted({
            row["show_title"]
            for row in matches
        })

        return (
            "I found these matching shows: "
            + ", ".join(titles[:5])
            + "."
        )

    return (
        "I couldn't find an answer in the television data. "
        "Try asking about a show, episode, cast, genre, "
        "schedule, or recommendation."
    )


# Module-level fallback memory, used when no conversation state is passed.
_default_conversation = {"last_show": None}


def chat(message, conversation=None):
    """Respond to a message and track the last show mentioned.

    Pass a per-user ``conversation`` dict to keep memory isolated
    between sessions (as the Streamlit app does).
    """
    if conversation is None:
        conversation = _default_conversation

    text = normalize(message)

    if text in ["exit", "quit", "bye"]:
        return "Goodbye! Enjoy your next show."

    # Resolve a follow-up question using the last mentioned show.
    follow_up_phrases = [
        "what about the cast",
        "what about the episodes",
        "what about the schedule",
        "what about the genre",
        "tell me more",
        "what else",
        "and the cast",
        "and the episodes",
        "and the schedule"
    ]

    if not find_show(message):
        if any(phrase in text for phrase in follow_up_phrases):
            if conversation["last_show"]:
                message = (
                    message + " " + conversation["last_show"]
                )

    title = find_show(message)

    if title:
        conversation["last_show"] = title

    return generate_response(message)
