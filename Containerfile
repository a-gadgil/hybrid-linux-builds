FROM scratch
COPY dist/objstore /objstore
ENTRYPOINT ["/objstore"]