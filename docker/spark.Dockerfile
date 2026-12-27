FROM eclipse-temurin:17.0.18_8-jre-jammy AS java
FROM python:3.11.14-slim-bookworm AS spark-runtime

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN python -m pip install --no-cache-dir pyspark==4.0.1 py4j==0.10.9.9 numpy==2.2.6 \
    && java -version && python --version

WORKDIR /app
COPY src/streaming/ src/streaming/
COPY src/collection/prepare.py src/collection/prepare.py
COPY src/transformations/ src/transformations/
COPY src/ml/ src/ml/
LABEL org.opencontainers.image.title="SmartEnergy AI"

FROM spark-runtime AS api-runtime
COPY app/api/requirements.txt app/api/requirements.txt
RUN python -m pip install --no-cache-dir -r app/api/requirements.txt && python -m pip check
COPY app/api/ app/api/

FROM spark-runtime AS notebook-runtime
RUN python -m pip install --no-cache-dir nbconvert==7.16.6 nbformat==5.10.4 \
    ipykernel==6.29.5 matplotlib==3.10.3 matplotlib-inline==0.1.7 pandas==2.2.3 \
    && python -m pip check
