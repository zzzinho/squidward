# squidward 워커가 작업마다 새로 띄우는 claude 실행 이미지. 격리를 확인한 버전으로 고정.
FROM node:22-slim
RUN npm install -g @anthropic-ai/claude-code@2.1.358 && npm cache clean --force
RUN useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin claude
ENV DISABLE_AUTOUPDATER=1
USER 10001:10001
WORKDIR /home/claude
