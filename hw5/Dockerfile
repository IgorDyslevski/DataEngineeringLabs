FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.44.13
COPY pairs.py .
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "pairs.py"]
