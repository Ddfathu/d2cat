#!/usr/bin/env bash
# Build d2cat TANPA Gradle — pipeline manual aapt2 + kotlinc + d8 (pola webmini).
set -e
JDK=~/android-toolchain/jdk17
KOTLINC=~/android-toolchain/kotlinc/bin/kotlinc
BT=~/android-toolchain/sdk/build-tools/34.0.0
AJ=~/android-toolchain/sdk/platforms/android-34/android.jar
KEYSTORE=~/workspace/wacall-signing/d2cat.keystore
VERSION_CODE=22
VERSION_NAME=0.3.19

export JAVA_HOME=$JDK PATH=$JDK/bin:$PATH
cd "$(dirname "$0")"
mkdir -p build

# 1) compile resource
$BT/aapt2 compile --dir res -o build/res-compiled.zip
# 2) link -> base.apk
$BT/aapt2 link -o build/base.apk -I $AJ --manifest AndroidManifest.xml \
  --min-sdk-version 26 --target-sdk-version 34 \
  --version-code $VERSION_CODE --version-name $VERSION_NAME build/res-compiled.zip
# 3) compile Kotlin
$KOTLINC src/MainActivity.kt -cp $AJ -include-runtime -d build/classes.jar 2>&1 | tee build/kotlinc.log
if grep -q "error:" build/kotlinc.log; then echo "KOTLINC ERRORS — stop"; exit 1; fi
# 4) dex
rm -rf build/dex && mkdir -p build/dex
$BT/d8 --lib $AJ --output build/dex build/classes.jar 2>&1 | grep -v "kotlin.Metadata\|metadata" || true
# 5) rakit APK: classes.dex di root + assets/call.html + assets/meow.wav
cp build/base.apk build/unsigned.apk
(cd build/dex && zip -q ../unsigned.apk classes.dex)
zip -q build/unsigned.apk assets/call.html assets/meow.wav
# 6) align + sign
$BT/zipalign -f 4 build/unsigned.apk build/aligned.apk
$BT/apksigner sign --ks $KEYSTORE --ks-pass pass:<KEYSTORE_PASSWORD> --key-pass pass:<KEYSTORE_PASSWORD> --out d2cat-v$VERSION_NAME.apk build/aligned.apk
$BT/apksigner verify d2cat-v$VERSION_NAME.apk
echo "OK -> d2cat-v$VERSION_NAME.apk"
