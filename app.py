"""Streamlit chat interface for the TV chatbot."""

import streamlit as st

from tv_chatbot import chat

st.set_page_config(page_title="TV Chatbot", page_icon="📺")

st.title("TV Chatbot")
st.write(
    "Ask about shows, episodes, cast, schedules, genres, "
    "or recommendations."
)

# Per-session chat history and conversation memory.
if "messages" not in st.session_state:
    st.session_state.messages = []

if "conversation" not in st.session_state:
    st.session_state.conversation = {"last_show": None}

if not st.session_state.messages:
    st.caption(
        'Try: "Tell me about The Office", "What about the cast?", '
        '"Recommend a comedy show".'
    )


def render_message(message):
    """Display a message, preserving line breaks in multi-line answers."""
    with st.chat_message(message["role"]):
        st.markdown(message["content"].replace("\n", "  \n"))


# Render the conversation history.
for message in st.session_state.messages:
    render_message(message)

# Chat input pinned to the bottom of the page.
user_message = st.chat_input("Ask about a TV show...")

if user_message:
    render_message({"role": "user", "content": user_message})

    response = chat(user_message, st.session_state.conversation)

    render_message({"role": "assistant", "content": response})

    st.session_state.messages.append(
        {"role": "user", "content": user_message}
    )
    st.session_state.messages.append(
        {"role": "assistant", "content": response}
    )
