package main

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
)

// clockTick is Linux `CLK_TCK`: `/proc/<pid>/stat` counts CPU time in 1/100 s units.
const clockTick = 100

type procSample struct {
	cpuSeconds float64
	rssBytes   int64
}

// readProc reads `utime + stime` from `/proc/<pid>/stat` and `VmRSS` from `/proc/<pid>/status`.
func readProc(pid int) (procSample, error) {
	if pid <= 0 {
		return procSample{}, fmt.Errorf("no pid to sample")
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return procSample{}, err
	}
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 {
		return procSample{}, fmt.Errorf("/proc/%d/stat: no comm field", pid)
	}
	fields := bytes.Fields(stat[end+1:])
	if len(fields) < 13 {
		return procSample{}, fmt.Errorf("/proc/%d/stat: %d fields", pid, len(fields))
	}
	utime, err := strconv.ParseInt(string(fields[11]), 10, 64)
	if err != nil {
		return procSample{}, fmt.Errorf("/proc/%d/stat utime: %w", pid, err)
	}
	stime, err := strconv.ParseInt(string(fields[12]), 10, 64)
	if err != nil {
		return procSample{}, fmt.Errorf("/proc/%d/stat stime: %w", pid, err)
	}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return procSample{}, err
	}
	return procSample{cpuSeconds: float64(utime+stime) / clockTick, rssBytes: vmRSS(status)}, nil
}

// vmRSS is the `VmRSS:` line of `/proc/<pid>/status`, in bytes (the file reports KiB).
func vmRSS(status []byte) int64 {
	for _, line := range bytes.Split(status, []byte("\n")) {
		rest, ok := bytes.CutPrefix(line, []byte("VmRSS:"))
		if !ok {
			continue
		}
		trimmed := bytes.TrimSpace(rest)
		trimmed = bytes.TrimSuffix(trimmed, []byte("kB"))
		kb, err := strconv.ParseInt(string(bytes.TrimSpace(trimmed)), 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}
