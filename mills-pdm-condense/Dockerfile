# One image for every role; Condense's ENVs panel sets APP (see main.py).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app PORT=8080
EXPOSE 8080
CMD ["python", "main.py"]
