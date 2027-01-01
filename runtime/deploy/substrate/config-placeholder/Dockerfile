FROM scratch AS empty
WORKDIR /empty

FROM scratch
# Emit an unpackable layer with no root filesystem entries.
COPY --from=empty /empty/ /
