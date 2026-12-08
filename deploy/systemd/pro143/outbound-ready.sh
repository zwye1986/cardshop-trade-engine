#!/bin/bash
set -euo pipefail

holder_pid=$(systemctl show -p MainPID --value qw-pro143-te-netns.service)
if [[ ! "$holder_pid" =~ ^[1-9][0-9]*$ ]]; then
    echo 'FATAL: holder MainPID unavailable' >&2
    exit 1
fi

# slirp4netns 配好网络后向 ready-fd 写入 ASCII 1；EOF 或其他内容不能放行引擎。
# exec 保持 slirp 为 MainPID，出站退出时继续由 systemd 按原 BindsTo 关系停机。
exec slirp4netns --configure --mtu=65520 --disable-host-loopback --enable-ipv6 \
    --ready-fd=3 "$holder_pid" tap0 3> >(
        if IFS= read -r -n 1 ready && [[ "$ready" == 1 ]]; then
            exec systemd-notify --ready
        fi
        echo 'FATAL: slirp4netns did not signal network readiness' >&2
        exit 1
    )
