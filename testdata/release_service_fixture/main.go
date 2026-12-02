package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
)

var version = "dev"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(version)
		return
	}
	if len(os.Args) == 4 && os.Args[1] == "daemon" {
		if version == "v1.2.3" {
			self, err := os.Executable()
			if err != nil {
				os.Exit(2)
			}
			self, err = filepath.EvalSymlinks(self)
			if err != nil || os.WriteFile(os.Args[2]+".candidate", []byte(version+"\n"+self+"\n"), 0600) != nil {
				os.Exit(2)
			}
			os.Exit(1)
		}
		pidFile, err := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err == nil {
			self, err := os.Executable()
			if err != nil {
				os.Exit(2)
			}
			child := exec.Command(self, "watch")
			child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
			if err := child.Start(); err != nil {
				os.Exit(2)
			}
			_, _ = pidFile.WriteString(strconv.Itoa(child.Process.Pid))
			_ = pidFile.Close()
			go func() { _ = child.Wait() }()
		} else if !os.IsExist(err) {
			os.Exit(2)
		}
		_ = os.Remove(os.Args[3])
		listener, err := net.Listen("unix", os.Args[3])
		if err != nil {
			os.Exit(2)
		}
		defer listener.Close()
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				_, _ = bufio.NewReader(conn).ReadString('\n')
				_, _ = fmt.Fprintln(conn, `{"ok":false,"code":2,"error":"unknown operation"}`)
				_ = conn.Close()
			}
		}()
	} else if len(os.Args) != 2 || os.Args[1] != "watch" {
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
}
