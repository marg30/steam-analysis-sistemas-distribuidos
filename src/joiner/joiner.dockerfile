FROM python:3.9-slim as joiner

ARG input_queue
ARG output_queue

COPY . /app
WORKDIR /app

RUN pip install --no-cache-dir pika

CMD ["python", "main.py", "-i", "${input_queue}", "-o", "${output_queue}"]
