# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## AGE CALCULATOR

# COMMAND ----------

from datetime import date

birth=input("Enter your birthdate (YYYY-MM-DD):") #user to enter the dates in this format

year ,month ,day =map(int ,birth.split("-")) #split it into year,month and day

birthdate =date(year ,month ,day) #date object of the birthday
today =date.today()

age = today.year -birthdate.year-((today.month,today.day)<(birthdate.month,birthdate.day)) #calculation of age from todays year

print(f"You are {age}years old.")