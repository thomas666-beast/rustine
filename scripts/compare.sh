#!/usr/bin/env bash
out=results.txt
{
  echo "== machine =="
  uname -srm
  lscpu | grep -E 'Model name|^CPU\(s\)'
  rustc --version
  command -v go >/dev/null && go version
  echo "vm.max_map_count=$(cat /proc/sys/vm/max_map_count)"

  echo; echo "== rustine benches =="
  for b in sched goroutines; do
    cargo bench --features coroutines --bench "$b" 2>&1 \
      | grep -E 'time:|thrpt:|^[a-z0-9_]+(/[a-z0-9_]+)?$'
  done

  echo; echo "== rustine many =="
  cargo build --release --features coroutines --example many 2>/dev/null
  for n in 10000 30000 100000; do
    echo "-- n=$n"
    /usr/bin/time -v target/release/examples/many "$n" 2>&1 \
      | grep -E 'goroutines parked|all finished|panicked|Maximum resident|Exit status'
  done

  if [ -n "$GO_DIR" ]; then
    echo; echo "== go bench =="
    (cd "$GO_DIR" && go test -bench . -benchmem 2>&1 | grep -E 'Benchmark|ok|FAIL')
    echo; echo "== go many =="
    for n in 10000 30000 100000; do
      echo "-- n=$n"
      (cd "$GO_DIR" && /usr/bin/time -v go run many.go "$n" 2>&1 \
        | grep -E 'goroutines parked|all finished|Maximum resident')
    done
  fi
} | tee "$out"
echo "wrote $out"
