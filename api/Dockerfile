FROM python:3.11-slim

RUN useradd --create-home app
WORKDIR /home/app

# Copie et installation des dépendances AVANT le code source (optimisation du cache)
RUN pip install --no-cache-dir fastapi==0.110.0 uvicorn==0.29.0 pymongo==4.6.3

COPY --chown=app:app src/ ./src/

EXPOSE 3001
USER app
CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "3001"]