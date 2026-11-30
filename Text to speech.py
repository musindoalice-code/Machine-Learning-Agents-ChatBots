# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## TEXT TO SPEECH

# COMMAND ----------

pip install gtts


# COMMAND ----------

# DBTITLE 1,IMPORT GTTS
from gtts import gTTS
text="Hello Ally! welcome to python text to speech"
tts=gTTS(text=text,lang="en") #Creating an object and pass an object to it in english language
tts.save("speech.mp3") #file name and save
print("speech saved as speech.mp3")

# COMMAND ----------

# DBTITLE 1,PLAY THE AUDIO
import base64

with open("speech.mp3", "rb") as f:
    audio_b64 = base64.b64encode(f.read()).decode()

displayHTML(
    f"""<audio controls autoplay style='width:400px'>
      <source src='data:audio/mpeg;base64,{audio_b64}' type='audio/mpeg'>
    </audio>"""
)