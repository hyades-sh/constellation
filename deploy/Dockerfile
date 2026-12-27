FROM gcr.io/distroless/base-debian12:nonroot
WORKDIR /
COPY constellation /constellation
COPY --chmod=0555 bundles /bundles
USER 65532:65532
ENTRYPOINT ["/constellation"]
