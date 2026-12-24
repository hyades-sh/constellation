# Optional Linux CPU characterization

Build with CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" ./cmd/node-characterize (or amd64). Run ./node-characterize -cpu 2 only on a host where temporary CPU load is acceptable. Requires taskset, CPUFreq and a readable CPU thermal zone. No governor or frequency settings are changed.

One worker is pinned to the selected logical CPU. Eight six-second profiles run in both orders. WorkMS and WaitMS are wall-clock targets. ThreadMS is CPU time per cycle from the thread accounting delta over the entire profile. SleepMS measures elapsed sleep including wake-up delays. BusyPct measures CPU time as a percentage of one core. MHz samples scaling_cur_freq every 47 ms for the shared policy. Celsius tracks the hottest CPU sensor every 470 ms. The command stops at 70 C by default. A lower threshold can be set with -max-celsius.

Use one JSON line per profile and pass. Compare both passes and inspect actual duty cycles. Other tasks on the same policy can affect frequency. The passive node collector never invokes this command.
