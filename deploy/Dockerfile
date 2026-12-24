FROM scratch
COPY constellation /constellation
COPY --chmod=0555 bundles /bundles
USER 65532:65532
ENTRYPOINT ["/constellation"]
