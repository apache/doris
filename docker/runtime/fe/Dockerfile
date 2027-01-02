# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# how to use Dockerfile.
# this is dockerfile for build doris fe image
# when build youself image.
# 1. pull binary from official website and decompress into resource directory that the level equals with this Dockerfile.
# 2. untar xxxx.tar.gz in resource/{arch} directory, makesure your doris package real version and target arch.
# 3. run commad docker build -t xxx.doris.fe:xx -f Dockerfile --build-arg DORIS_VERSION=2.1.2 --build-arg JAVA_VERSION=8

# we have support buildx for amd64 and arm64 architecture image build.
# get the binary from doris github and utar into resource, update the directory as apache-`version(example:2.0.1)`-bin-`architecture(amd64/arm64)` mode.

ARG JAVA_VERSION=21
ARG BASE_IMAGE=apache/doris:base-8.0-ubuntu26.04-jdk${JAVA_VERSION}
FROM ${BASE_IMAGE} AS artifacts

ARG TARGETARCH

ARG DORIS_VERSION="x.x.x"

COPY resource/${TARGETARCH:-amd64}/apache-doris-${DORIS_VERSION}-bin-*/fe /artifacts/fe
# Exclude these before the final COPY: deleting them afterwards would leave
# the bundled private keys and Arthas dependencies in a shipped image layer.
RUN rm -rf /artifacts/fe/arthas /artifacts/fe/mysql_ssl_default_certificate

FROM ${BASE_IMAGE} AS runtime

ARG DORIS_UID=10001
ARG DORIS_GID=10001

RUN for id in "${DORIS_UID}" "${DORIS_GID}"; do \
        case "${id}" in ""|0*|*[!0-9]*) \
            echo "DORIS_UID and DORIS_GID must be positive decimal IDs" >&2; exit 1 ;; \
        esac; \
        if [ "${#id}" -gt 10 ] || [ "${id}" -gt 4294967294 ]; then \
            echo "DORIS_UID and DORIS_GID must not exceed 4294967294" >&2; exit 1; \
        fi; \
    done && \
    groupadd --gid "${DORIS_GID}" doris && \
    useradd --uid "${DORIS_UID}" --gid "${DORIS_GID}" --create-home --shell /bin/bash doris

ENV HOME=/home/doris

# set environment variables
ENV JAVA_HOME=/usr/lib/jvm/java
ENV PATH=$PATH:$JAVA_HOME/bin:/opt/apache-doris/fe/bin

COPY --from=artifacts --chown=${DORIS_UID}:${DORIS_GID} /artifacts/fe /opt/apache-doris/fe

COPY resource/init_fe.sh /usr/local/bin/

COPY resource/fe_*.sh /opt/apache-doris/

# when you use beijing zone, please enable the set.
# RUN ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime

# Create writable runtime directories before dropping privileges.
RUN mkdir -p /opt/apache-doris/fe/log /opt/apache-doris/fe/doris-meta && \
    chown "${DORIS_UID}:${DORIS_GID}" /opt/apache-doris /opt/apache-doris/fe/log /opt/apache-doris/fe/doris-meta && \
    ln -sf /opt/apache-doris/fe/conf/krb5.conf /etc/krb5.conf

USER ${DORIS_UID}:${DORIS_GID}

WORKDIR /opt/apache-doris

ENTRYPOINT ["bash","init_fe.sh"]
