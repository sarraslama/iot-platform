# L'image officielle s'exécute déjà avec l'utilisateur non-root "airflow" : on ne
# repasse jamais en root (pip install --user n'est pas nécessaire, l'image utilise un
# environnement Python propre à l'utilisateur airflow).
FROM apache/airflow:2.9.3-python3.11

ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.11

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
# On fige apache-airflow + les contraintes officielles pour ne pas casser ses dépendances
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Dossiers montés en volumes nommés : créés ici pour qu'ils appartiennent à airflow
RUN mkdir -p /opt/airflow/state /opt/airflow/data-lake /opt/airflow/logs

COPY --chown=airflow:root start.sh /opt/airflow/start.sh
COPY --chown=airflow:root dags/ /opt/airflow/dags/

EXPOSE 8080
CMD ["bash", "/opt/airflow/start.sh"]
