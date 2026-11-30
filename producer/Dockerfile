FROM python:3.11-slim

RUN useradd --create-home app
WORKDIR /home/app

RUN pip install --no-cache-dir kafka-python-ng==2.2.2

COPY --chown=app:app src/ ./src/

USER app
CMD ["python", "-u", "src/producer.py"]