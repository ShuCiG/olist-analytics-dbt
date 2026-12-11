# Airflow 3 + Cosmos. dbt and dlt live in a separate venv (/opt/project-venv)
# built from uv.lock: same versions as local dev and CI, and no dependency clash
# with Airflow's own packages. Cosmos calls dbt from there as a subprocess.
# Base images by digest (a tag can be re-pushed); Dependabot proposes updates
FROM apache/airflow:3.4.0-python3.12@sha256:818f94affc5bd7ce0be0cc04f2ace09aa8382e65190a73a08881229ff32700cb

COPY --from=ghcr.io/astral-sh/uv:0.10.4@sha256:4cac394b6b72846f8a85a7a0e577c6d61d4e17fe2ccee65d9451a8b3c9efb4ac /uv /usr/local/bin/uv

# Airflow side: Cosmos, and sqlglot for the column lineage the producer's callback
# sends (lineage/columns.py, D87); pinned against Airflow's constraint file.
# The version is the base image's own ENV AIRFLOW_VERSION (= the FROM tag), so pin and
# constraint file cannot drift from the base (#311: Dependabot edited only the FROM line
# once). tests/test_airflow_version.py bans literal versions here; check_dags.py compares
# the installed airflow with the same variable.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "astronomer-cosmos==1.16.0" \
    sqlglot \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# Security pins for packages the base image and the constraint file bring in. They are in
# no repo lock file on the Airflow side, so Dependabot misses them (#300, #452).
# soupsieve below 4.0.0 (CVE-2026-126190, via beautifulsoup4 <- redshift_connector): same
# version and hashes as the edr venv. filelock below 4.3.0 (lock races, file tampering):
# same version and hashes as uv.lock. Both kept in step by hand.
# pip 26.3.1: the base image's pip 26.2.2 vendors urllib3 2.7.0 and msgpack 1.1.2 (#491).
# virtualenv 21.17.3 (via Cosmos): older ones bundle pip 26.0.1 / 26.2.2 seed wheels, which
# carry certifi 2026.1.4 (critical), urllib3 1.26.20 / 2.7.0, msgpack 1.1.2.
# dnspython 2.9.2 (via email-validator). Removed rather than pinned (#491): litellm (base
# image leftover, nothing requires or imports it) and ray (only the Google provider's
# Ray operators use it, no DAG here does; its jar and vendored aiohttp carried 15+ highs).
COPY --chown=airflow: airflow/security-requirements.txt /tmp/security-requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r /tmp/security-requirements.txt \
    && pip uninstall --yes litellm ray \
    && python -c "import bs4, dns.version, filelock, pip, virtualenv; from soupsieve import select; print('bs4', bs4.__version__, 'filelock', filelock.__version__, 'pip', pip.__version__, 'dnspython', dns.version.version, 'virtualenv', virtualenv.__version__)" \
    && rm /tmp/security-requirements.txt

# Scheduler fix: a deferred task whose trigger fires within seconds is not failed by
# the stale executor success of its pre-deferral exit (#285, D115, apache/airflow#71580).
# The build fails when the code to patch changed: review it on every Airflow upgrade.
COPY --chown=airflow: airflow/patches/scheduler_resume.py /tmp/scheduler_resume.py
RUN python /tmp/scheduler_resume.py && rm /tmp/scheduler_resume.py

# Project side: dbt + dlt from the lock file, and MetricFlow for the metric_drivers
# task (D110). No other dependency group: pyspark/delta (tsql), streamlit, fastapi are
# not used by the DAGs, and the pyspark jars carried critical CVEs (#491)
ENV UV_PROJECT_ENVIRONMENT=/opt/project-venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy
USER root
# Named-volume mount points must exist and be owned by airflow, or Docker
# creates them root-owned
RUN mkdir -p /opt/project-venv /opt/edr-venv /opt/project /home/airflow/.cache/kagglehub /home/airflow/.dlt /opt/dbt-cache \
    && chown -R airflow: /opt/project-venv /home/airflow/.cache /home/airflow/.dlt /opt/dbt-cache \
    && chown airflow:0 /opt/project /opt/edr-venv
USER airflow
COPY --chown=airflow: pyproject.toml uv.lock /tmp/project/
RUN cd /tmp/project \
    && uv sync --frozen --no-default-groups --group metricflow --no-install-project --no-cache \
    && rm -rf /tmp/project

# Elementary's CLI (edr) for the report task: its own venv (it would downgrade
# networkx in the project venv, D38), from the hash-pinned lock CD uses too. The
# packages of edr's internal dbt project are installed here, and the venv is group
# writable: edr runs dbt in that project, as whatever uid compose gives the task.
COPY --chown=airflow: .github/edr-requirements.txt /tmp/edr-requirements.txt
RUN uv venv --allow-existing /opt/edr-venv \
    && uv pip install --python /opt/edr-venv --require-hashes --no-cache -r /tmp/edr-requirements.txt \
    && cd /opt/edr-venv/lib/python3.12/site-packages/elementary/monitor/dbt_project \
    && /opt/edr-venv/bin/dbt deps \
    && rm -rf logs /tmp/edr-requirements.txt \
    && chmod -R g+rwX /opt/edr-venv

# The project itself, baked in (prod-like): the image is one immutable version of
# the code, tagged and labelled with its git commit. dbt packages and the manifest
# Cosmos renders the DAGs from are built here, so containers start ready.
# Live edit instead: docker-compose.dev.yml mounts the repo over /opt/project.
# Group 0 + g+w: compose may run the image as another uid in group 0 (AIRFLOW_UID),
# and dbt writes target/ and logs/ next to the project.
COPY --chown=airflow:0 . /opt/project
RUN cd /opt/project/transform \
    && /opt/project-venv/bin/dbt deps \
    && /opt/project-venv/bin/dbt parse --target-path target_airflow \
    && rm -rf logs \
    && chmod -R g+rwX /opt/project
ARG GIT_SHA=unknown
LABEL org.opencontainers.image.source="https://github.com/ShuCiG/olist-analytics-dbt" \
      org.opencontainers.image.revision="${GIT_SHA}"
ENV OLIST_GIT_SHA=${GIT_SHA}
