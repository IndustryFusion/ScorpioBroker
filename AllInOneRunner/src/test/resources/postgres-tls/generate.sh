#!/bin/sh
#
# Copyright (c) 2026 IndustryFusion Foundation
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# The certificates of PostgresTlsTest, for tests only (valid 100 years, keys without protection):
#   ca.pem                      the CA the broker is given (POSTGRES_SSLROOTCERT)
#   other-ca.pem                a CA the broker is not given
#   server-localhost.p12        a server certificate for localhost, signed by ca.pem
#   server-wrong-name.p12       a server certificate for wrong.example, signed by ca.pem
#   server-other-ca.p12         a server certificate for localhost, signed by other-ca.pem
# The PKCS12 files have the password "test". Run in this directory to make them again.
set -eu
cd "$(dirname "$0")"
work=$(mktemp -d)
ca() {  # ca <name> <common name>
    openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj "/CN=$2" \
        -keyout "$work/$1.key" -out "$1.pem" -addext basicConstraints=critical,CA:TRUE 2>/dev/null
}
server() {  # server <name> <dns name> <ca>
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$2" -keyout "$work/$1.key" -out "$work/$1.csr" 2>/dev/null
    printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$2" > "$work/$1.ext"
    openssl x509 -req -in "$work/$1.csr" -CA "$3.pem" -CAkey "$work/$3.key" -CAcreateserial -days 36500 \
        -extfile "$work/$1.ext" -out "$work/$1.pem" 2>/dev/null
    openssl pkcs12 -export -inkey "$work/$1.key" -in "$work/$1.pem" -name server -passout pass:test -out "$1.p12"
}
ca ca "Scorpio test CA"
ca other-ca "Another test CA"
server server-localhost localhost ca
server server-wrong-name wrong.example ca
server server-other-ca localhost other-ca
rm -rf "$work"
