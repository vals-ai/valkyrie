FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.5@sha256:32a7bb39b496babbd997b0a39a4d66c126bdaf5661b302bf6f06abda8deca6ff /uv /bin/
COPY pyproject.toml uv.lock /opt/responses_gateway/
RUN UV_PROJECT_ENVIRONMENT=/opt/responses_gateway/venv UV_PYTHON_DOWNLOADS=never \
    uv sync --project /opt/responses_gateway --locked --no-dev --no-cache

COPY adapter.py mock_upstream.py oidc_issuer.py /opt/responses_gateway/
WORKDIR /opt/responses_gateway
USER 65534
EXPOSE 8080
ENTRYPOINT ["/opt/responses_gateway/venv/bin/python"]
CMD ["adapter.py"]
