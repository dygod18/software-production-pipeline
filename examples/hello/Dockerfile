FROM python:3.12-slim AS app
WORKDIR /app
COPY src/ src/
EXPOSE 8000
USER 10001
CMD ["python", "-m", "src.app"]

FROM app AS test
USER root
RUN pip install --no-cache-dir pytest==8.4.2
COPY tests/ tests/
USER 10001
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider", "--junitxml=/tmp/spp-junit.xml", "tests"]

FROM app
