FROM apache/airflow:2.10.3

USER root

RUN apt-get update && apt-get install -y \
    curl \
    wget \
    gnupg \
    lsb-release \
    build-essential \
    libpq-dev \
    libx11-6 \
    libx11-xcb1 \
    libxcb1 \
    libxcomposite1 \
    libxcursor1 \
    libxdamage1 \
    libxext6 \
    libxi6 \
    libglib2.0-0 \
    libnss3 \
    libgdk-pixbuf2.0-0 \
    libgtk-3-0 \
    libasound2 \
    libgfortran5 \
    python3-dev \
    unrar-free \
    p7zip-full \
    openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ARG SEVENZIP_VER=2501
RUN set -eux; \
    wget -qO /tmp/7zip.tar.xz "https://www.7-zip.org/a/7z${SEVENZIP_VER}-linux-x64.tar.xz"; \
    mkdir -p /opt/7zip; \
    tar -xf /tmp/7zip.tar.xz -C /opt/7zip; \
    ln -sf /opt/7zip/7zz /usr/local/bin/7zz; \
    rm -f /tmp/7zip.tar.xz; \
    /usr/local/bin/7zz | head -n 2   

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

USER airflow

RUN pip install --upgrade pip

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

USER root
RUN python -m playwright install --with-deps chromium

USER airflow
RUN python -m playwright install chromium

RUN pip list