//go:build !unix

package logfile

import "errors"

func dup2(int, int) error {
	return errors.New("descriptor redirection is unsupported on this platform")
}
