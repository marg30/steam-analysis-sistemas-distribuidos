FROM python:3.9.7-slim
RUN pip3 install pika
COPY src/node /node
COPY src/udp /udp