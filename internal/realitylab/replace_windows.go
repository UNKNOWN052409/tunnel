//go:build windows

package realitylab

import (
	"syscall"
	"unsafe"
)

const (
	moveFileReplaceExisting = 0x1
	moveFileWriteThrough    = 0x8
)

var moveFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("MoveFileExW")

// replaceFile publishes a fully written temporary file over an existing file.
// os.Rename does not replace an existing destination on Windows, so use the
// native same-volume replacement primitive while retaining write-through
// behavior after the caller has flushed the temporary file.
func replaceFile(oldPath, newPath string) error {
	oldUTF16, err := syscall.UTF16PtrFromString(oldPath)
	if err != nil {
		return err
	}
	newUTF16, err := syscall.UTF16PtrFromString(newPath)
	if err != nil {
		return err
	}
	flags := uintptr(moveFileReplaceExisting | moveFileWriteThrough)
	result, _, callErr := moveFileEx.Call(
		uintptr(unsafe.Pointer(oldUTF16)),
		uintptr(unsafe.Pointer(newUTF16)),
		flags,
	)
	if result != 0 {
		return nil
	}
	if callErr != syscall.Errno(0) {
		return callErr
	}
	return syscall.EINVAL
}
