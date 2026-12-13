# Business gateway image.
#
# The binary is built on the host (GOOS=linux GOARCH=amd64) and copied in, so
# the build needs no Go toolchain image. A tiny certs stage supplies the CA
# bundle required by the embedded LLM proxy's outbound HTTPS; the final image
# stays scratch (no shell, no package manager).
FROM alpine:3.20 AS certs
RUN apk add --no-cache ca-certificates

FROM scratch

COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY gateway /gateway

# Logs go to stderr, which is all a 12-factor service needs.
ENTRYPOINT ["/gateway"]
