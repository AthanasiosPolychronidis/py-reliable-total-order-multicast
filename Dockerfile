FROM ubuntu:latest
LABEL authors="theen"

ENTRYPOINT ["top", "-b"]