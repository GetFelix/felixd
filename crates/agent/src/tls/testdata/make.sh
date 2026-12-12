#!/usr/bin/env bash
# Writes the test certificates in this directory. Test use only: the keys are
# public. Run from anywhere; the files land beside this script.
#
#   ca.pem             a CA, the only issuer here
#   server.pem/.key    localhost and 127.0.0.1, for the test servers
#   client-a.pem/.key  one client certificate
#   client-b.pem/.key  the next one, as a rotation writes it
#   other-ca.pem       a CA that issued none of these
set -euo pipefail
cd "$(dirname "$0")"
days=36500
key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1" 2>/dev/null; }

key ca.key
openssl req -x509 -new -key ca.key -sha256 -days $days -subj "/CN=felixd test CA" \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out ca.pem

key other-ca.key
openssl req -x509 -new -key other-ca.key -sha256 -days $days -subj "/CN=felixd other CA" \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out other-ca.pem
rm other-ca.key

leaf() {
  local name=$1 subject=$2 ext=$3
  key "$name.key"
  openssl req -new -key "$name.key" -subj "/CN=$subject" -out "$name.csr"
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -sha256 -days $days \
    -extfile <(printf '%s\n' "$ext") -out "$name.pem" 2>/dev/null
  rm "$name.csr"
}
leaf server localhost "basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1"
leaf client-a felixd-node-a "basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth"
leaf client-b felixd-node-b "basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth"
rm -f ca.key ca.srl
