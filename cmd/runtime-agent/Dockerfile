# Privileged per-node runtime agent (M3: gVisor + Kata/QEMU memory snapshot drivers).
# The Go binary is built on the host (CGO_ENABLED=0) and copied in; the image
# supplies minimal runtime tools: GNU tar (xattrs/ACLs), zstd, iproute2, iptables,
# nsenter (util-linux), mount/umount (busybox from the Alpine base), e2fsprogs
# (mkfs.ext4) and e2fsprogs-extra (debugfs) for sparse guest ext4 disks.
FROM alpine:3.20
RUN apk add --no-cache ca-certificates tar zstd iproute2 iptables util-linux acl e2fsprogs e2fsprogs-extra
COPY runtime-agent /runtime-agent
ENTRYPOINT ["/runtime-agent"]
