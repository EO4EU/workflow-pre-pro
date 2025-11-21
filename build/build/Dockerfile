ARG BASE_TAG=dev
FROM registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/pre-pro/base:${BASE_TAG}

ARG BASE_TAG
ENV APP_ENVIRON=${BASE_TAG}
ARG APP_VERSION
ENV APP_VERSION=${APP_VERSION}

WORKDIR /home/app

# copy to a system directory so that it can be ran from all locations 
COPY pre_pro pre_pro

# User for running the user scripts
RUN mkdir -p /home/user &&\
    addgroup -S user &&\
    adduser -S user -G user &&\
    chown -R user:user /home/user &&\
    chmod 777 /home/user

CMD [ "python3", "-m", "pre_pro.app" ]
