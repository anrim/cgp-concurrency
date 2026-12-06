FROM rust:1-alpine AS development
WORKDIR /src
COPY main.rs .
RUN rustc --test main.rs -o tests && ./tests
RUN rustc -O -C target-feature=+crt-static -C strip=symbols main.rs -o /greet

FROM scratch
COPY --from=development /greet /greet
USER 65532:65532
ENTRYPOINT ["/greet"]
