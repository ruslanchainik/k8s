FROM python:3.14-slim

WORKDIR /app
RUN pip install --no-cache-dir boto3==1.43.116 psutil==7.2.2

COPY src/ /app/
COPY hw3_results/top100_*.csv /app/hw3_results/

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    S3_BUCKET=hh-lake \
    S3_KEY=it_vacancies_2024.csv

ENTRYPOINT ["python", "/app/entrypoint.py"]
CMD ["mapreduce.py", "--workers", "4", "--chunk-mb", "32"]
