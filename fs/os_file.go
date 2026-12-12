package fs

import (
	"os"
)

type OSFile struct {
	fd   *os.File
	size int64
}

func openOSFile(name string) (File, error) {
	fd, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	// get the file size
	stat, err := fd.Stat()
	if err != nil {
		return nil, err
	}
	return &OSFile{fd: fd, size: stat.Size()}, nil
}

func (of *OSFile) Read(p []byte) (n int, err error) {
	return of.fd.Read(p)
}

func (of *OSFile) ReadAt(b []byte, off int64) (n int, err error) {
	return of.fd.ReadAt(b, off)
}

func (of *OSFile) Write(p []byte) (n int, err error) {
	return of.fd.Write(p)
}

func (of *OSFile) WriteAt(b []byte, off int64) (n int, err error) {
	n, err = of.fd.WriteAt(b, off)
	// Keep the cached size coherent with writes that extend the file
	// (e.g. reusing a free bucket at a high offset).
	if end := off + int64(n); end > of.size {
		of.size = end
	}
	return n, err
}

// Truncate changes the size of the file to the given absolute size,
// matching the semantics of os.File.Truncate.
func (of *OSFile) Truncate(size int64) error {
	err := of.fd.Truncate(size)
	if err != nil {
		return err
	}
	of.size = size
	return nil
}

func (of *OSFile) Size() int64 {
	return of.size
}

func (of *OSFile) Sync() error {
	return of.fd.Sync()
}

func (of *OSFile) Close() error {
	return of.fd.Close()
}
