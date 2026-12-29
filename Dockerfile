FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY node.py .
USER nobody
EXPOSE 8000
CMD ["python", "node.py"]
