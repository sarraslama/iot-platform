FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

RUN groupadd --system app && useradd --system --gid app --home-dir /app --shell /usr/sbin/nologin app
WORKDIR /app

# 1) fichier de dépendances seul -> la couche « pip install » est réutilisée par le cache
#    de build tant que requirements.txt ne change pas (une modif de code ne la reconstruit pas)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2) le code, qui change souvent, en dernier
COPY --chown=app:app src/ ./src/

USER app
EXPOSE 3001
CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "3001", "--workers", "2", "--proxy-headers"]
