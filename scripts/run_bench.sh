#!/bin/bash
make
mkdir -p run
./server --port 50707 --dir run &
SRV_PID=$!
sleep 0.5
for n in 1 5 10; do
  ./client --port 50707 --bench $n --count 50 --csv run/t7.csv
done
kill -INT $SRV_PID
wait $SRV_PID
