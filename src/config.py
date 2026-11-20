import os

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "rustfsadmin")
S3_REGION = os.getenv("S3_REGION", "us-east-1")
BUCKET = os.getenv("S3_BUCKET", "hh-lake")
KEY = os.getenv("S3_KEY", "it_vacancies_2024.csv")
RESULTS_PREFIX = "results"

ANALYST_ROLES = (
    "Аналитик",
    "Системный аналитик",
    "Бизнес-аналитик",
    "BI-аналитик, аналитик данных",
    "Продуктовый аналитик",
    "Руководитель отдела аналитики",
)

RESULTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "results")


def parse_skills(raw: str) -> list[str]:
    return sorted({s.strip(" ") for s in raw.split(";") if s.strip(" ")})
