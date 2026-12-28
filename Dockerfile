FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pulse.py api.py analytics.py ./
ENV PYTHONUNBUFFERED=1
# run without root; a new /data volume takes its owner from this folder
RUN useradd --uid 10001 --create-home app && mkdir /data && chown app /data
USER 10001
ENTRYPOINT ["python"]
