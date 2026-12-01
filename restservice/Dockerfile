FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY apiservice.py .

ENV PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["fastapi", "run", "apiservice.py", "--host", "0.0.0.0", "--port", "8000"]
