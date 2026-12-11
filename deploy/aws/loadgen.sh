#!/bin/bash
# First boot of the load generator (loadgen.tf), run by cloud-init as root:
# Python 3.11 (the harness needs tomllib) in a virtualenv, and limits high
# enough for tens of thousands of connections. deploy/aws/experiment.py copies
# the harness to ~ec2-user/flashsale and installs its packages into the venv.
# Log: /var/log/cloud-init-output.log
set -euxo pipefail

dnf install -y python3.11 python3.11-pip tar
python3.11 -m venv /opt/loadgen/venv
/opt/loadgen/venv/bin/pip install --upgrade pip
chown -R ec2-user:ec2-user /opt/loadgen

# One open file per connection. experiment.py raises the soft limit to this
# with `ulimit -n` before it starts the harness.
cat > /etc/security/limits.d/90-loadgen.conf <<'EOF'
ec2-user soft nofile 65536
ec2-user hard nofile 65536
EOF

# Resolve through systemd-resolved's cache (127.0.0.53) instead of sending every
# lookup to the VPC resolver. The harness looks up the ALB name for every new
# connection, and the lookup blocks the whole Locust process
# (GEVENT_RESOLVER=block). Through the VPC resolver a lookup took 8.4 ms (at
# most ~120 new connections/s per process), and past 1024 packets/s per
# network interface the resolver drops them (ethtool -S:
# linklocal_allowance_exceeded): a dropped lookup stops the process for the 5 s
# resolver timeout, requests time out meanwhile, reconnect, look up again. In
# e2-pilot2-lua (2026-12-11) the client fell to ~140 requests/s while the
# system was idle. From the cache a lookup takes 0.25 ms.
# AL2023 turns the stub listener off (/usr/lib/systemd/resolved.conf.d/
# resolved-disable-stub-listener.conf); this drop-in sorts after it.
mkdir -p /etc/systemd/resolved.conf.d
printf '[Resolve]\nDNSStubListener=yes\n' > /etc/systemd/resolved.conf.d/zz-loadgen-stub.conf
systemctl restart systemd-resolved
ln -sf /run/systemd/resolve/stub-resolv.conf /etc/resolv.conf

# Every connection to the ALB takes a local port.
cat > /etc/sysctl.d/90-loadgen.conf <<'EOF'
net.ipv4.ip_local_port_range = 1024 65000
net.ipv4.tcp_tw_reuse = 1
EOF
sysctl --system
