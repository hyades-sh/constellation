#!/bin/bash
# agx15 kümesine (control-plane) iki tünel: kubectl (16443) ve registry (30500).
# Açıksa dokunmaz, kapalıysa açar. Bağlantı ölürse ssh ~90 sn içinde kendiliğinden kapanır,
# bir sonraki çağrıda yeniden açılır.
set -euo pipefail

open() {  # yerel port, uzak port
  nc -z localhost "$1" 2>/dev/null && return
  ssh -fN -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 \
      -L "$1:192.168.50.16:$2" agx15
  echo "tünel açıldı: localhost:$1 -> 192.168.50.16:$2"
}

open 16443 6443    # kubectl
open 30500 30500   # registry
