FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y default-jre-headless && \
    apt-get clean

WORKDIR /app
COPY . /app

RUN pip3 install -r requirements.txt

ENV PYSPARK_PYTHON=python3