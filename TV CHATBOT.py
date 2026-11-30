# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC TV chatbot in Databricks

# COMMAND ----------

# MAGIC %md
# MAGIC This guide builds a working Python chatbot that can answer questions about television shows, episodes, schedules, cast members, genres, and recommendations.
# MAGIC The chatbot will use a simple intent matcher and retrieval system, first without an AI model or API key, then switch to an LLM endpoint using one configuration variable.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Feature	            Example question
# MAGIC Show information	"Tell me about The Office"
# MAGIC Episodes	        "What episodes are available for Stranger Things?"
# MAGIC Schedule	        "When is The Office on?"
# MAGIC Cast	            "Who stars in Stranger Things?"
# MAGIC Genres	            "Show me some comedy shows"
# MAGIC Recommendations     "Recommend a science fiction show"
# MAGIC Conversation	    "Tell me more about that show"

# COMMAND ----------

# MAGIC %md
# MAGIC Step 1 — Install the required package

# COMMAND ----------

# MAGIC %pip install requests

# COMMAND ----------

# MAGIC %md
# MAGIC Step 2 — Import the libraries and configure the chatbot

# COMMAND ----------

import re
import requests
from datetime import datetime
from pyspark.sql import functions as F

# Set to False to use the rule-based chatbot.
# Set to True to use an LLM endpoint.
USE_LLM = False

# Used only when USE_LLM = True.
LLM_ENDPOINT = "YOUR_DATABRICKS_ENDPOINT_NAME"

# Used only when USE_LLM = True.
# Create this secret in your Databricks secret scope.
SECRET_SCOPE = "YOUR_SECRET_SCOPE"
SECRET_KEY = "YOUR_SECRET_KEY"

print("TV chatbot configuration loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 3 — Create sample television data

# COMMAND ----------

# MAGIC %md
# MAGIC Creating a small dataset containing shows, episodes, cast members, genres, and schedules so the chatbot can be tested immediately.

# COMMAND ----------

tv_data = [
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

tv_df = spark.createDataFrame(tv_data)

display(tv_df)

# COMMAND ----------

# Choose "sample", "delta", or "csv".
DATA_SOURCE = "sample"

if DATA_SOURCE == "delta":
    tv_df = spark.table("YOUR_TABLE_NAME")

elif DATA_SOURCE == "csv":
    # Replace with the location of your CSV file in DBFS or a Unity Catalog Volume.
    CSV_PATH = "dbfs:/FileStore/YOUR_TV_DATA.csv"

    tv_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(CSV_PATH)
    )

# Standardize column names.
tv_df = tv_df.toDF(*[
    c.strip().lower().replace(" ", "_")
    for c in tv_df.columns
])

required_columns = [
    "show_title",
    "genre",
    "cast",
    "episode_title",
    "season",
    "episode_number",
    "schedule",
    "description"
]

missing_columns = [
    c for c in required_columns
    if c not in tv_df.columns
]

if missing_columns:
    raise ValueError(f"Missing required columns: {missing_columns}")

# Keep the fields required by the chatbot.
tv_df = tv_df.select(*required_columns)

# Convert to a local collection for the small-data retrieval chatbot.
tv_records = tv_df.fillna("").collect()

tv_records = [
    row.asDict(recursive=True)
    for row in tv_records
]

print(f"Loaded {len(tv_records)} television records.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 5 — Build the television retrieval functions

# COMMAND ----------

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


print("Retrieval functions are ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 6 — Create the intent matcher
# MAGIC
# MAGIC Purpose: Identify what the user wants to know before retrieving relevant television data.

# COMMAND ----------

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


print(detect_intent("Who stars in Stranger Things?"))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 7 — Build the chatbot response generator

# COMMAND ----------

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


print(generate_response("Tell me about The Office"))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 8 — Add conversational memory

# COMMAND ----------

conversation = {
    "last_show": None
}


def chat(message):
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


print(chat("Tell me about Stranger Things"))
print(chat("What about the cast?"))

# COMMAND ----------

# MAGIC %md
# MAGIC Step 9 — Add the optional LLM endpoint

# COMMAND ----------

# MAGIC %md
# MAGIC Purpose: Allow the chatbot to use a Databricks Foundation Model endpoint instead of the rule-based response generator.
# MAGIC
# MAGIC This example uses a Databricks serving endpoint that accepts chat-completion requests. It assumes the endpoint supports the OpenAI-compatible chat format.

# COMMAND ----------

def call_llm(message):
    token = dbutils.secrets.get(
        scope=SECRET_SCOPE,
        key=SECRET_KEY
    )

    workspace_url = spark.conf.get(
        "spark.databricks.workspaceUrl"
    )

    endpoint_url = (
        f"https://{workspace_url}/serving-endpoints/"
        f"{LLM_ENDPOINT}/invocations"
    )

    # Retrieve relevant television records for the LLM.
    title = find_show(message)

    if title:
        context = get_show_records(title)
    else:
        context = search_records(message)

    context_text = "\n".join(
        str(row) for row in context[:10]
    )

    payload = {
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are a television content assistant. "
                    "Answer using the supplied television data. "
                    "Do not invent schedules, cast members, "
                    "episodes, or other facts. "
                    "If the answer is missing, say so.\n\n"
                    f"Television data:\n{context_text}"
                )
            },
            {
                "role": "user",
                "content": message
            }
        ],
        "temperature": 0.2,
        "max_tokens": 500
    }

    response = requests.post(
        endpoint_url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        },
        json=payload,
        timeout=60
    )

    response.raise_for_status()

    result = response.json()

    return result["choices"][0]["message"]["content"]


def chatbot(message):
    if USE_LLM:
        return call_llm(message)

    return chat(message)


print("Chatbot is ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC Step 10 — Create an interactive notebook chat interface
# MAGIC Purpose: Allow you to type questions and receive chatbot responses directly in the Databricks notebook.

# COMMAND ----------

def start_chat():
    print("TV Chatbot")
    print("Ask about shows, episodes, cast, schedules, genres, or recommendations.")
    print("Type 'exit' to stop.\n")

    while True:
        try:
            user_message = input("You: ")
        except EOFError:
            print("Input is not available in this notebook environment.")
            break

        if normalize(user_message) in ["exit", "quit", "bye"]:
            print("Bot:", chatbot(user_message))
            break

        response = chatbot(user_message)

        print("Bot:", response)
        print()


# Run this cell when you want to start chatting.
start_chat()

# COMMAND ----------

# MAGIC %md
# MAGIC Step 11 — Run a test conversation

# COMMAND ----------

# MAGIC %md
# MAGIC Purpose: Test the chatbot's main features and verify that it can maintain conversational context.

# COMMAND ----------

test_questions = [
    "Hello",
    "Tell me about The Office",
    "Who stars in The Office?",
    "What episodes are available for The Office?",
    "When is The Office on?",
    "Recommend a science fiction show",
    "What about the cast?",
    "Show me some comedy shows",
    "Tell me about a show that is not in the data"
]

for question in test_questions:
    print("You:", question)
    print("Bot:", chatbot(question))
    print("-" * 60)