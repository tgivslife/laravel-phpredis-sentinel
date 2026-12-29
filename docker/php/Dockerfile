# The Linux environment the tests run in against the servers: PHP on Debian, where the Linux error messages were
# measured (glibc words some socket errors differently from Alpine's musl), phpredis in the version asked for, pcntl
# and posix, Composer, and the Docker CLI, which drives the servers through the host's Docker socket.

# A PHP version, such as 8.5: see compose.yaml.
ARG PHP_VERSION
FROM php:${PHP_VERSION}-cli-trixie

# A phpredis release, such as 6.3.0, or `stable` for the newest on PECL: see compose.yaml.
ARG PHPREDIS_VERSION

# From PHP 8.6 on, the image has neither `pecl` nor mbstring, which Laravel needs: phpredis is built from its source on
# PECL instead, and mbstring where it is missing.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends libonig-dev unzip \
    && rm -rf /var/lib/apt/lists/* \
    && docker-php-source extract \
    && if [ "$PHPREDIS_VERSION" = stable ]; then PHPREDIS_VERSION=$(curl --proto '=https' -fsSL https://pecl.php.net/rest/r/redis/stable.txt); fi \
    && curl --proto '=https' -fsSL "https://pecl.php.net/get/redis-$PHPREDIS_VERSION.tgz" --output /tmp/redis.tgz \
    && mkdir /usr/src/php/ext/redis \
    && tar -xzf /tmp/redis.tgz --directory /usr/src/php/ext/redis --strip-components=1 \
    && rm /tmp/redis.tgz \
    && docker-php-ext-install pcntl redis \
    && if ! php -m | grep -qx mbstring; then docker-php-ext-install mbstring; fi \
    && docker-php-source delete \
    && mv "$PHP_INI_DIR/php.ini-development" "$PHP_INI_DIR/php.ini"

# Run by the `certs` service, from this image: a script bind-mounted instead would not be found when Compose runs in
# this container, since the daemon resolves a bind mount's source on the host.
COPY make-certs.php /usr/local/bin/make-certs.php

COPY --from=composer:2 /usr/bin/composer /usr/local/bin/composer
COPY --from=docker:29-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:29-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
