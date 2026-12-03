FROM python:3.12-slim AS wheel
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src/ src/
RUN pip wheel --wheel-dir /wheels .

FROM python:3.12-slim
RUN groupadd --gid 10001 spp && useradd --uid 10001 --gid 10001 --no-create-home spp
COPY --from=wheel /wheels /wheels
RUN pip install --no-index --find-links=/wheels software-production-pipeline && rm -rf /wheels
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["spp"]
CMD ["serve", "--config", "/etc/spp/config.json", "--data-dir", "/data", "--host", "0.0.0.0"]
