FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build-env

RUN mkdir /app
WORKDIR /app

ARG version=dev
ARG commit=HEAD

# Copy Go module files first for better layer caching
COPY go.mod go.sum ./
RUN go mod download

# Copy the entire source code
COPY . .

# Must stay static (CGO_ENABLED=0): hi/static has no libc
RUN cd ./cmd/finops-agent && set -e ;\
    CGO_ENABLED=0 go build -a -installsuffix cgo \
    -ldflags \
    "-X github.com/ibm/finops-agent/pkg/version.Version=${version} \
    -X github.com/ibm/finops-agent/pkg/version.GitCommit=${commit}" \
    -o /go/bin/app


# Review vex/ibm-finops-agent.openvex.json when changing the base
# Red Hat Hardened Image (distroless, ships CA certs + tzdata)
FROM registry.access.redhat.com/hi/static:latest@sha256:a40de62106cb9a119a7877dd1ebfa91ba7a3e6f1b300ee6cb299eaa48e348d3d
# hi/static defaults to /tmp; keep / like the previous ubi9-micro base
WORKDIR /

ARG commit
ARG version
ARG occommit

LABEL com.ibm-finops-agent.base.version="${version}"
LABEL com.ibm-finops-agent.base.commit="${commit}" 

# REQUIRED FOR RED HAT OPENSHIFT OPERATOR
LABEL name="ibm-finops-agent" \
    summary="IBM FinOps Agent" \
    description="IBM FinOps Agent" \
    vendor="IBM" \
    maintainer="kubecost-image-support@wwpdl.vnet.ibm.com" \
    version="${version}" \
    release="${version}"

ENV CONTAINERIZED="true"

# Add timezone data and set timezone to GMT
ENV TZ=UTC

ADD ./opencost/configs/default.json /models/default.json
ADD ./opencost/configs/azure.json /models/azure.json
ADD ./opencost/configs/aws.json /models/aws.json
ADD ./opencost/configs/gcp.json /models/gcp.json
ADD ./opencost/configs/awsreservationofferings.json /static/awsreservationofferings.json
ADD ./opencost/configs/alibaba.json /models/alibaba.json
COPY LICENSE /licenses/LICENSE

COPY --from=build-env /go/bin/app /go/bin/app
# 1001, not the base's 65532: the Helm chart runs every pod as runAsUser/fsGroup 1001
USER 1001

ENTRYPOINT ["/go/bin/app"]
