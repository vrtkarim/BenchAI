FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt \
    && install -d -o 10001 -g 10001 /data
COPY . ingestion/
USER 10001:10001
ENTRYPOINT ["python", "-m", "ingestion"]
