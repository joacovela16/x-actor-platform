#!/usr/bin/env bash
# Builds the flow server for the Raspberry Pi here and runs it there, behind its own Cloudflare tunnel.
#
#   modules/flow/server/deploy/deploy.sh                 build, copy the image and restart
#   PI=pi@otherpi.local TAG=v2 modules/flow/server/deploy/deploy.sh
#
# The first time it also creates the tunnel `flow` and its DNS record (with the cert.pem of cloudflared on the Pi) and an .env with
# a user `admin` and a random password, which it prints once. To add or change users: `java -jar flow-server.jar hash-password` and
# edit FLOW_USERS in ~/flow/.env on the Pi.
set -euo pipefail

PI="${PI:-pi@raspberrypi.local}"
HOST="${HOST:-flow.xbuilderlab.com}"
TUNNEL="${TUNNEL:-flow}"
TAG="${TAG:-$(git rev-parse --short HEAD)$(git diff --quiet || echo -dirty)}"
ROOT="$(git rev-parse --show-toplevel)"
HERE="$ROOT/modules/flow/server/deploy"
DIR=flow   # under the home of the user on the Pi

echo "== jar"
(cd "$ROOT" && sbt --client "flowServer/assembly")
cp "$ROOT/modules/flow/server/target/scala-2.13/flow-server.jar" "$HERE/context/"

echo "== image x-flow/server:$TAG (linux/arm64)"
docker buildx build --platform linux/arm64 -t "x-flow/server:$TAG" --load "$HERE/context"
rm -f "$HERE/context/flow-server.jar"

echo "== copy to $PI"
docker save "x-flow/server:$TAG" | gzip -1 | ssh "$PI" 'gunzip | docker load'
ssh "$PI" "mkdir -p ~/$DIR/cloudflared"
scp -q "$HERE/compose.yml" "$PI:$DIR/compose.yml"

echo "== tunnel $TUNNEL -> $HOST"
ssh "$PI" bash -s -- "$TUNNEL" "$HOST" "$DIR" <<'REMOTE'
set -euo pipefail
TUNNEL="$1"; HOST="$2"; DIR="$3"
cd ~/"$DIR"
id=$(cloudflared tunnel list -o json 2>/dev/null | python3 -c "import json,sys; print(next((t['id'] for t in json.load(sys.stdin) if t['name']=='$TUNNEL'), ''))")
if [ -z "$id" ]; then
  cloudflared tunnel create "$TUNNEL" >/dev/null
  id=$(cloudflared tunnel list -o json | python3 -c "import json,sys; print(next(t['id'] for t in json.load(sys.stdin) if t['name']=='$TUNNEL'))")
fi
[ -f "cloudflared/$id.json" ] || cp ~/.cloudflared/"$id".json cloudflared/
chmod 644 "cloudflared/$id.json"   # the container runs cloudflared as another user
cat > cloudflared/config.yml <<CFG
tunnel: $id
credentials-file: /etc/cloudflared/$id.json
ingress:
  - hostname: $HOST
    service: http://flow:8080
  - service: http_status:404
CFG
cloudflared tunnel route dns "$TUNNEL" "$HOST" 2>&1 | tail -1 || true
REMOTE

echo "== .env"
if ! ssh "$PI" "test -f ~/$DIR/.env"; then
  password="$(openssl rand -base64 18 | tr -d '/+=' | cut -c1-20)"
  hash="$(printf '%s\n' "$password" | java -jar "$ROOT/modules/flow/server/target/scala-2.13/flow-server.jar" hash-password)"
  hash="${hash//\$/\$\$}"   # compose reads $ in an env file as a variable: $$ is a literal $
  secret="$(openssl rand -hex 32)"
  ssh "$PI" "umask 077 && cat > ~/$DIR/.env" <<ENV
FLOW_USERS=admin:$hash
FLOW_SESSION_SECRET=$secret
ENV
  echo "   user admin, password: $password   (shown only now)"
fi

echo "== up"
ssh "$PI" "cd ~/$DIR && FLOW_TAG=$TAG docker compose up -d --wait --wait-timeout 180 && docker compose ps"
echo "== https://$HOST"
