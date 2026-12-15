FROM lakehouse:hw6

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY streaming ./streaming
COPY schemas ./schemas
ENTRYPOINT ["python", "-m", "streaming"]
