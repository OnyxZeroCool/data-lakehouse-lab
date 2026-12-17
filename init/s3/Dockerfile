FROM python:3.12-slim
RUN pip install --no-cache-dir boto3==1.43.117
COPY setup.py /bootstrap.py
CMD ["python", "-B", "/bootstrap.py"]
