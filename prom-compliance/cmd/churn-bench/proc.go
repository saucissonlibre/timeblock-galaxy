package main

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
)

// clockTick is Linux `CLK_TCK`: `/proc/<pid>/stat` counts CPU time in 1/100 s units. It is 100 on
// every Linux the bench runs on (a CGO-free binary cannot call sysconf to ask).
const clockTick = 100

// procSample is what one process cost at one instant: its own CPU time and resident memory.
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
	// Field 2 (`comm`) is parenthesised and may itself contain spaces and parentheses, so the
	// fields are counted from the last ')'.
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 {
		return procSample{}, fmt.Errorf("/proc/%d/stat: no comm field", pid)
	}
	// fields[0] is field 3 (state): utime is field 14, stime field 15.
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
		kb, err := strconv.ParseInt(string(bytes.TrimSpace(bytes.TrimSuffix(bytes.TrimSpace(rest), []byte("kB")))), 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}
