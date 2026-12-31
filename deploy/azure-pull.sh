#!/bin/bash
set -euo pipefail
cd "$HOME/iot"
exec 9>pull.lock
flock -n 9 || exit 0
export GH_TOKEN=$(cat token)
repo=$(cat repo)
api="repos/$repo/actions"
run=$(gh api "$api/workflows/iot.yml/runs?branch=main&event=push&per_page=1" | jq -r '.workflow_runs[0] | select(.conclusion=="success") | [.id,.head_sha] | @tsv')
[[ -n "$run" ]] || exit 0
read -r id sha <<< "$run"
[[ $sha =~ ^[0-9a-f]{40}$ ]] || exit 1
[[ $(readlink current || true) != "$PWD/releases/$sha" ]] || exit 0
artifact=$(gh api "$api/runs/$id/artifacts" | jq -r '.artifacts[]|select(.name=="azure-release" and .expired==false)|.id')
[[ $artifact =~ ^[0-9]+$ ]] || { echo 'No active azure-release for latest push'; exit 0; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
gh run download "$id" -R "$repo" -n azure-release -D "$tmp"
unset GH_TOKEN
mkdir -p "releases/$sha"
tar -xf "$tmp/config.tar" -C "releases/$sha"
gzip -dc "$tmp/images.gz" | docker load
bash "releases/$sha/deploy/run.sh"
echo "Deployed $sha"
