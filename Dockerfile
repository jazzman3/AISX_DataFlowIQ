FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml .
COPY dataflowiq ./dataflowiq
RUN pip install --no-cache-dir '.[enterprise]' && useradd -m -u 10001 app && mkdir /app/state && chown app:app /app/state
USER app
EXPOSE 8000
CMD ["dataflowiq","serve","--host","0.0.0.0"]
