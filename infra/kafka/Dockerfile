FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir --only-binary=:all: confluent-kafka==2.12.2
COPY admin.py .
USER 10001
ENTRYPOINT ["python", "admin.py"]
CMD ["init"]
