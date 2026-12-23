//go:build !embed_ui

package ui

import "io/fs"

func embeddedFS() (fs.FS, bool) {
	return nil, false
}
