//go:build windows

package main

import "syscall"

var (
	winmmDLL            = syscall.NewLazyDLL("winmm.dll")
	procTimeBeginPeriod = winmmDLL.NewProc("timeBeginPeriod")
	procTimeEndPeriod   = winmmDLL.NewProc("timeEndPeriod")
)

// enableHighResTimer lowers the Windows OS timer tick from 15.625 ms to 1 ms
// so 100 fps tickers and sub-10 ms pacing in Telemost/batcher fire on time.
func enableHighResTimer() func() {
	if r, _, _ := procTimeBeginPeriod.Call(1); r == 0 {
		return func() { _, _, _ = procTimeEndPeriod.Call(1) }
	}
	return func() {}
}
