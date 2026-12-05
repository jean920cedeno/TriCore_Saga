FROM python:3.12-slim
WORKDIR /app
COPY servicio-b/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY servicio-b/app ./app
COPY scripts/tools ./scripts/tools
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
