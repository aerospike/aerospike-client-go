# Metrics v3 conformance image for the Go client: the metricsdriver, plus the
# conformance repo's metrics/ rows and runner (rows.py). Build it with
# build-image.sh, which assembles the context from both repositories.
#
# Run (locally or as a Nexus custom client's command line):
#   python3 /conformance/metrics/rows.py --driver /usr/local/bin/metricsdriver \
#     --declarations /conformance/DECLARATIONS.yaml --seed HOST:PORT --namespace NS --json

FROM golang:1.23 AS build
WORKDIR /src
COPY go/ .
RUN CGO_ENABLED=0 go build -trimpath -o /out/metricsdriver ./tools/metricsdriver

FROM python:3.12-slim
RUN pip install --no-cache-dir PyYAML==6.0.3 \
	&& useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin conformance
COPY --from=build /out/metricsdriver /usr/local/bin/metricsdriver
COPY conformance/metrics/ /conformance/metrics/
COPY conformance/COMMIT /conformance/COMMIT
COPY go/tools/metricsdriver/conformance-declarations.yaml /conformance/DECLARATIONS.yaml
USER 10001
WORKDIR /tmp
CMD ["python3", "/conformance/metrics/rows.py", "--driver", "/usr/local/bin/metricsdriver", "--help"]
