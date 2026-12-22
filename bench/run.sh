#!/bin/bash
# Byte-compare micro benchmarks for FLINK-42016 / FLINK-42017 on x86.
# Each MemorySegment variant is compiled from source and put in front of flink-core on the classpath.
# Variants alternate fork by fork, so drift on a shared runner hits all of them equally.
set -u
cd "$(dirname "$0")"
OUT=${OUT:-results}; mkdir -p $OUT classes
mvn -B -q -ntp package -DskipTests
mvn -B -q -ntp dependency:build-classpath -Dmdep.outputFile=cp.txt
CP=$(cat cp.txt)
for v in variants/*; do
  n=$(basename $v); mkdir -p classes/$n
  javac --release 11 -nowarn -cp "$CP" -d classes/$n $v/MemorySegment.java 2>/dev/null || { echo "compile failed: $n"; exit 1; }
done
{ uname -m; lscpu | grep -E "Model name|^CPU\(s\)"; echo "simd: $(grep -o -w -E 'avx2|avx512f|avx512bw' /proc/cpuinfo | sort -u | tr '\n' ' ')"; java -version 2>&1 | head -1
  java -XX:+UnlockDiagnosticVMOptions -XX:+PrintFlagsFinal -version 2>/dev/null | grep -E "UseVectorizedMismatchIntrinsic|UseAVX "; } > $OUT/env.txt
cat $OUT/env.txt
J="java -cp"
run() { # <tag> <variant> <jmh args...>
  local tag=$1 v=$2; shift 2
  $J "classes/$v:target/classes:$CP" org.openjdk.jmh.Main "$@" -rf json -rff $OUT/$tag.json > $OUT/$tag.txt 2>&1
  echo "$(date +%T) $tag exit $?"
}
JMH="-f 1 -wi 3 -w 500ms -i 5 -r 500ms -p memory=$MEM"
for i in 1 2 3; do
  for v in base u128 t t4; do
    run $MEM-$v-f$i $v MemorySegmentCompareBenchmark $JMH -p length=16,23,64,100,256,1000 -p diff=LAST
    run $MEM-$v-first-f$i $v MemorySegmentCompareBenchmark $JMH -p length=16,256 -p diff=FIRST
  done
done
python3 summarize.py $OUT | tee $OUT/summary.md
