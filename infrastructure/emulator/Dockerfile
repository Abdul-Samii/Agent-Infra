FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal@sha256:61651abb4788ccd16a5b9425e6f0827798b9750ec9d038b2e8c23181972edcfa
COPY aws-emulator-x86_64.rpm /tmp/aws-emulator.rpm
RUN echo '574a980dec9216453bcc5dfb201c4170e74bd149120d1885d625d8e621e15d31  /tmp/aws-emulator.rpm' | sha256sum -c - && \
    rpm -i /tmp/aws-emulator.rpm && rm /tmp/aws-emulator.rpm && \
    mkdir -p /home/emulator && chown 1000 /home/emulator
USER 1000
ENV HOME=/home/emulator
ENTRYPOINT ["/usr/bin/aws-emulator"]
