FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pulse.py api.py analytics.py ./
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python"]
