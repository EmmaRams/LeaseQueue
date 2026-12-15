// Package wal stores checksummed, length-delimited transactions. Its single
// caller must stop on any append error: commit status is then uncertain.
package wal

/*
#include <unistd.h>
#include <errno.h>
// Optional test-only hooks. These are scoped to this append function. No
// general interposition of other files or of the SQLite payment store.
extern void lq_cut(int, long long, int) __attribute__((weak));
static int commit_record(int fd, char* data, int n) {
    off_t start = lseek(fd,0,SEEK_END);
    if (start<0) return errno;
    if (lq_cut) lq_cut(fd,start,1);
    while (n>0) {
        ssize_t used = write(fd,data,n);
        if (used<0 && errno==EINTR) continue;
        if (used<=0) return used<0 ? errno : EIO;
        n-=used;
        data+=used;
    }
    if (lq_cut) lq_cut(fd,start,2);
    if (fsync(fd)<0) return errno;
    if (lq_cut) lq_cut(fd,start,3);
    return 0;
}
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

const maxRecord = 64 << 20

var crc = crc32.MakeTable(crc32.Castagnoli)
var enc = binary.LittleEndian

type Log struct {
	file, lock *os.File
	Syncs      int
}

func frame(body []byte) []byte {
	out := make([]byte, 16+len(body))
	copy(out, "LQ02")
	enc.PutUint32(out[4:], uint32(len(body)))
	enc.PutUint32(out[8:], crc32.Checksum(body, crc))
	enc.PutUint32(out[12:], crc32.Checksum(out[:12], crc))
	copy(out[16:], body)
	return out
}

// Publish a fully synced initial identity frame under a stable name.
// The lock file is never renamed. The parent directory must already exist.
func initialize(path string, identity []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".init-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(frame(identity))
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func Open(path, identity string, apply func([]byte) error) (*Log, error) {
	if len(identity) == 0 || len(identity) > 4096 {
		return nil, errors.New("invalid identity")
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	l := &Log{lock: lock}
	ok := false
	defer func() {
		if !ok {
			l.Close()
		}
	}()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, err
	}
	if _, err = os.Stat(path); os.IsNotExist(err) {
		if err = initialize(path, []byte(identity)); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	l.file, err = os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	var at int64
	for {
		var head [16]byte
		_, err = io.ReadFull(l.file, head[:])
		if err == io.EOF && at > 0 {
			break
		}
		var data []byte
		if err == nil {
			size := enc.Uint32(head[4:])
			if string(head[:4]) != "LQ02" || size == 0 || size > maxRecord ||
				enc.Uint32(head[12:]) != crc32.Checksum(head[:12], crc) {
				return nil, fmt.Errorf("corrupt header at %d", at)
			}
			data = make([]byte, size)
			_, err = io.ReadFull(l.file, data)
		}
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			if at == 0 {
				return nil, errors.New("missing WAL identity")
			}
			if err = l.file.Truncate(at); err != nil {
				return nil, err
			}
			if err = l.file.Sync(); err != nil {
				return nil, err
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if crc32.Checksum(data, crc) != enc.Uint32(head[8:]) {
			return nil, fmt.Errorf("corrupt payload at %d", at)
		}
		if at == 0 {
			if !bytes.Equal(data, []byte(identity)) {
				return nil, errors.New("wrong cluster, key or node identity")
			}
		} else if err = apply(data); err != nil {
			return nil, err
		}
		at += 16 + int64(len(data))
	}
	// A previous writer could have exited after writing a complete frame
	// but before sync. Force such a frame before publishing recovered state.
	if err = l.file.Sync(); err != nil {
		return nil, err
	}
	ok = true
	return l, nil
}

func (l *Log) Append(body []byte) error {
	if len(body) == 0 || len(body) > maxRecord {
		return errors.New("invalid frame size")
	}
	rec := frame(body)
	n := C.commit_record(C.int(l.file.Fd()), (*C.char)(unsafe.Pointer(&rec[0])), C.int(len(rec)))
	if n != 0 {
		return syscall.Errno(n)
	}
	l.Syncs++
	return nil
}
func (l *Log) Close() {
	if l.file != nil {
		l.file.Close()
	}
	l.lock.Close()
}
