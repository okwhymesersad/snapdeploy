FROM denoland/deno:alpine
WORKDIR /app
COPY main.ts .
RUN deno cache main.ts
ENV PORT=8080
EXPOSE 8080
CMD ["deno", "run", "--allow-net", "--allow-env", "main.ts"]
