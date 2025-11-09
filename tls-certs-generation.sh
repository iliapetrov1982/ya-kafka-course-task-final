#!/usr/bin/env bash

set -e
set -u
set -o pipefail

# Generate CA, sign broker keys, create keystore/truststore.

PASS=your-password
PKI_DIR=pki
mkdir -p $PKI_DIR/main-cluster $PKI_DIR/reserve-cluster tmp

cat > tmp/openssl.cnf <<'EOF'
[ req ]
default_bits       = 2048
distinguished_name = req_distinguished_name
x509_extensions    = v3_ca
string_mask        = utf8only
prompt             = no

[ req_distinguished_name ]
C  = DE
ST = Berlin
L  = Berlin
O  = ABC GmbH
OU = Dev
CN = Demo-CA

[ v3_ca ]
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid:always,issuer
basicConstraints = critical, CA:true
keyUsage = critical, digitalSignature, cRLSign, keyCertSign

[ v3_server ]
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid,issuer
basicConstraints = CA:false
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names

[ alt_names ]
DNS.1 = localhost
DNS.2 = kafka-main-1
DNS.3 = kafka-main-2
DNS.4 = kafka-main-3
DNS.5 = kafka-reserve-1
DNS.6 = kafka-reserve-2
DNS.7 = kafka-reserve-3
EOF

echo "==> CA"
openssl req -x509 -nodes -new -newkey rsa:2048 -days 3650 \
  -keyout $PKI_DIR/ca.key -out $PKI_DIR/ca.crt -config tmp/openssl.cnf

sign_server () {
  local keystore=$1
  local alias=$2
  local outdir=$3

  # 1) private key и CSR (via keytool)
  keytool -genkeypair -alias $alias -keyalg RSA -keysize 2048 -validity 3650 \
    -keystore $outdir/$keystore -storepass $PASS -keypass $PASS \
    -dname "CN=$alias, OU=Dev, O=ABC GmbH, L=Berlin, S=Berlin, C=DE"

  keytool -certreq -alias $alias -keystore $outdir/$keystore -storepass $PASS \
    -file tmp/$alias.csr -dname "CN=$alias, OU=Dev, O=ABC GmbH, L=Berlin, S=Berlin, C=DE"

  # 2) issuing of server certificate from CA with SAN
  openssl x509 -req -in tmp/$alias.csr -CA $PKI_DIR/ca.crt -CAkey $PKI_DIR/ca.key -CAcreateserial \
    -out tmp/$alias.crt -days 3650 -extensions v3_server -extfile tmp/openssl.cnf

  # 3) importing of CA and server cert into keystore
  keytool -import -noprompt -alias CARoot -file $PKI_DIR/ca.crt \
    -keystore $outdir/$keystore -storepass $PASS

  keytool -import -noprompt -alias $alias -file tmp/$alias.crt \
    -keystore $outdir/$keystore -storepass $PASS
}

echo "==> Server keystore for the main cluster"
sign_server kafka-main-1.keystore.jks kafka-main-1 $PKI_DIR/main-cluster
sign_server kafka-main-2.keystore.jks kafka-main-2 $PKI_DIR/main-cluster
sign_server kafka-main-3.keystore.jks kafka-main-3 $PKI_DIR/main-cluster

echo "==> Server keystore for the reserve cluster"
sign_server kafka-reserve-1.keystore.jks kafka-reserve-1 $PKI_DIR/reserve-cluster
sign_server kafka-reserve-2.keystore.jks kafka-reserve-2 $PKI_DIR/reserve-cluster
sign_server kafka-reserve-3.keystore.jks kafka-reserve-3 $PKI_DIR/reserve-cluster

echo "==> Truststore (CA)"
keytool -import -noprompt -alias CARoot -file $PKI_DIR/ca.crt \
  -keystore $PKI_DIR/main-cluster/kafka.truststore.jks -storepass $PASS
keytool -import -noprompt -alias CARoot -file $PKI_DIR/ca.crt \
  -keystore $PKI_DIR/reserve-cluster/kafka.truststore.jks -storepass $PASS

echo $PASS > $PKI_DIR/main-cluster/keystore_creds
echo $PASS > $PKI_DIR/main-cluster/key_creds
echo $PASS > $PKI_DIR/main-cluster/truststore_creds
echo $PASS > $PKI_DIR/reserve-cluster/keystore_creds
echo $PASS > $PKI_DIR/reserve-cluster/key_creds
echo $PASS > $PKI_DIR/reserve-cluster/truststore_creds

echo "Done"
