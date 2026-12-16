# Contexte de construction : streaming/ (voir infra/docker-compose.yml)
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY producteur/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producteur/ /app/
COPY reference/villes.csv /app/reference/villes.csv
COPY reference/commercants_surveilles.csv /app/reference/commercants_surveilles.csv
CMD ["python", "producteur.py"]
