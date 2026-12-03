#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 || -z "$1" || -z "$2" || -z "$3" ]]; then
  echo "Usage: $0 <user@host[:port]> <known_hosts> <private_key>" >&2
  exit 2
fi

target="$1"
known_hosts="$2"
private_key="$3"

if [[ "$target" != *@* ]]; then
  echo "ci-ssh: target must be user@host or user@host:port" >&2
  exit 2
fi

ssh_user="${target%@*}"
hostport="${target#*@}"
ssh_host="$hostport"
ssh_port="22"
if [[ "$hostport" =~ ^(.+):([0-9]+)$ ]]; then
  ssh_host="${BASH_REMATCH[1]}"
  ssh_port="${BASH_REMATCH[2]}"
fi
if [[ -z "$ssh_user" || -z "$ssh_host" ]]; then
  echo "ci-ssh: invalid target user/host" >&2
  exit 2
fi

ssh_dir="${HOME}/.ssh"
mkdir -p "$ssh_dir"
chmod 700 "$ssh_dir"

printf '%s\n' "$known_hosts" > "${ssh_dir}/known_hosts"
chmod 644 "${ssh_dir}/known_hosts"

(
  umask 077
  printf '%s\n' "$private_key" > "${ssh_dir}/deploy_key"
  cat > "${ssh_dir}/config" <<EOF
Host crf-deploy-target
  HostName ${ssh_host}
  User ${ssh_user}
  Port ${ssh_port}
  StrictHostKeyChecking yes
  UserKnownHostsFile ${ssh_dir}/known_hosts
  IdentityFile ${ssh_dir}/deploy_key
  IdentitiesOnly yes
  ServerAliveInterval 15
  ServerAliveCountMax 4
EOF
)
chmod 600 "${ssh_dir}/deploy_key" "${ssh_dir}/config"
