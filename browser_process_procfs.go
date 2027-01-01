//go:build !darwin

package panewire

import "os"

func systemBrowserSource() browserSource {
	return browserSource{link: os.Readlink, read: os.ReadFile}
}
