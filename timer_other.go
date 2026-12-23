//go:build !windows

package main

func enableHighResTimer() func() { return func() {} }
