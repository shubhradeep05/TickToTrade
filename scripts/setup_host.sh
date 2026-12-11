#!/usr/bin/env bash
# Host set-up (§17.1). WSL resets these on restart, so run it after each boot.
# On this machine multicast on loopback already worked without changes; these are needed on
# hosts where `ip link show lo` lacks MULTICAST or receive buffers are small.
set -x
sudo ip link set lo multicast on
sudo ip route add 239.192.0.0/14 dev lo 2>/dev/null || true
# bigger UDP receive buffers (fewer self-inflicted drops; check `netstat -su` receive buffer errors)
sudo sysctl -w net.core.rmem_max=33554432 net.core.rmem_default=8388608
# check the CPU clock is safe for rdtsc
grep -o -w 'constant_tsc\|nonstop_tsc' /proc/cpuinfo | sort -u
lscpu -e   # physical cores vs hyper-threads, for pinning
