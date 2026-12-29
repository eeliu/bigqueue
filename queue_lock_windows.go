package bigqueue

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002
	errorLockViolation      = syscall.Errno(33)

	// Reserve one byte at this fixed offset beyond the JSON owner record so
	// other processes can read the record while the lock is held.
	queueLockByte = 64 * 1024
)

var (
	queueLockKernel32 = syscall.NewLazyDLL("kernel32.dll")
	lockFileEx        = queueLockKernel32.NewProc("LockFileEx")
	unlockFileEx      = queueLockKernel32.NewProc("UnlockFileEx")
)

// openQueueLockFile shares read and write access so other processes can open
// the file and contend on LockFileEx. It opens reparse points themselves so
// the owner record can never overwrite a symlink target.
func openQueueLockFile(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE, nil, syscall.OPEN_ALWAYS,
		syscall.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, err
	}

	var info syscall.ByHandleFileInformation
	err = syscall.GetFileInformationByHandle(handle, &info)
	const unsupportedAttributes = syscall.FILE_ATTRIBUTE_DIRECTORY | syscall.FILE_ATTRIBUTE_REPARSE_POINT
	if err == nil && (info.FileAttributes&unsupportedAttributes != 0 || info.NumberOfLinks != 1) {
		err = errors.New("expected a regular file with one link")
	}
	if err != nil {
		_ = syscall.CloseHandle(handle)
		return nil, err
	}
	return os.NewFile(uintptr(handle), path), nil
}

func tryLockQueueFile(file *os.File) error {
	byteRange := syscall.Overlapped{Offset: queueLockByte}
	ok, _, err := lockFileEx.Call(file.Fd(), lockfileExclusiveLock|lockfileFailImmediately,
		0, 1, 0, uintptr(unsafe.Pointer(&byteRange)))
	if ok != 0 {
		return nil
	}
	if err == errorLockViolation {
		return ErrQueueInUse
	}
	return err
}

// Release the single-byte range explicitly before closing so a subsequent
// open can acquire the lock as soon as Close returns.
func closeQueueDirectoryLock(file *os.File) error {
	byteRange := syscall.Overlapped{Offset: queueLockByte}
	ok, _, err := unlockFileEx.Call(file.Fd(), 0, 1, 0, uintptr(unsafe.Pointer(&byteRange)))
	if ok != 0 {
		err = nil
	}
	return errors.Join(err, file.Close())
}
