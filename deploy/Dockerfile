# Build the in-cluster watchdog image.
#
# Build from the REPO ROOT (the realcluster module uses `replace => ../`, so the
# parent module must be in the build context):
#
#   # one time: generate realcluster/go.sum on a machine with internet
#   (cd realcluster && go mod tidy)
#
#   docker build -t pipeline-watchdog:latest -f deploy/Dockerfile .
#   kind load docker-image pipeline-watchdog:latest --name watchdog-demo
#
FROM golang:1.22 AS build
WORKDIR /src
# Copy the whole repo so the parent module (the replace target) is present.
COPY . .
WORKDIR /src/realcluster
RUN go mod download && CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/watchdog-k8s .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/watchdog-k8s /watchdog-k8s
USER nonroot:nonroot
EXPOSE 9090
ENTRYPOINT ["/watchdog-k8s"]
