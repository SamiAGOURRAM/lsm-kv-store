package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const offsetLenght = 4

// WAL is an interface that embeds the io.ReadWriteSeeker interface.
type WAL interface {
	io.ReadWriteSeeker
	WriteOp(op byte, key []byte, value []byte, maxBytes int) error
	MoveWaterMark(offset int64) (int64, error)
	FlushToDisk() error
}

type WalDB struct {
	mutex     sync.RWMutex
	f         io.ReadWriteSeeker
	waterMark int64
	maxSize   uint32
}

// Create a Write Ahead Log file
func NewWAL(maxSize uint32, filename string) *WalDB {
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR, 0755)
	if err != nil {
		return nil
	}

	startOffset, _ := file.Seek(0, io.SeekStart)
	endOffset, _ := file.Seek(0, io.SeekEnd)

	if startOffset == endOffset {
		file.Seek(0, io.SeekStart)
		if _, err := file.Write([]byte(MagicNumber)); err != nil {
			return nil
		}
		if _, err := file.Write([]byte{0, 0, 0, 0}); err != nil {
			return nil
		}

		return &WalDB{
			f:         file,
			waterMark: 0,
			maxSize:   maxSize,
		}

	} //file is empty, new File

	file.Seek(0, io.SeekStart)

	magicNumber := make([]byte, len(MagicNumber))

	file.Read(magicNumber)

	if string(magicNumber) != MagicNumber {
		panic("incorrect Wal filename")
	}

	watermarkBytes := make([]byte, offsetLenght)

	file.Read(watermarkBytes)

	watermark := binary.LittleEndian.Uint32(watermarkBytes)

	return &WalDB{
		f:         file,
		waterMark: int64(watermark),
		maxSize:   maxSize,
	}

}

func (wal *WalDB) isEmpty() bool {

	// Get the size of the file
	endPosition, err := wal.f.Seek(0, io.SeekEnd)

	if err != nil {
		// Handle the error, e.g., log it or return false
		return false
	}

	// Compare waterMark with the size of the file
	return wal.waterMark == endPosition

}

// Writes an operation in WAL
func (wal *WalDB) WriteOp(op Operation, key []byte, value []byte, maxBytes int) error {

	buffer, err := encode(op, key, value, maxBytes)

	if err != nil {
		return errors.New("Failed to encode buffer")
	}

	if _, err := wal.f.Seek(0, io.SeekEnd); err != nil {
		return err
	}

	n, err := wal.f.Write(buffer)

	if err != nil {
		wal.MoveWaterMark(int64(n)) // this ignores the bytes that we just wrote in the WAL,
		return fmt.Errorf("Error writing to WAL file: %v", err)
	}
	return nil
}

func (wal *WalDB) isFull() bool {
	fileSize, _ := wal.f.Seek(0, io.SeekEnd)
	return uint32(fileSize) == wal.maxSize
}

// Move watermark by an offset and returns the new watermark
func (wal *WalDB) MoveWaterMark(offset int64) (int64, error) {

	_, err := wal.f.Seek(wal.waterMark+offset, io.SeekStart)
	if err != nil {
		return -1, err
	}

	of, err := wal.getOffset()
	if err != nil {
		return -1, err
	}

	err = wal.SetOffset(of + uint32(offset))

	if err != nil {
		return -1, err
	}

	wal.waterMark += offset
	return wal.waterMark, nil
}

func (wal *WalDB) getOffset() (uint32, error) {

	offset := MagicNumberLength

	_, err := wal.f.Seek(int64(offset), io.SeekStart)

	if err != nil {
		return 0, err
	}

	offsetBytes := make([]byte, offsetLenght)

	_, err = wal.f.Read(offsetBytes)
	if err != nil {
		return 0, err
	}

	return binary.LittleEndian.Uint32(offsetBytes), nil
}

func (wal *WalDB) SetOffset(entry uint32) error {

	offset := MagicNumberLength

	_, err := wal.f.Seek(int64(offset), io.SeekStart)

	if err != nil {
		return err
	}
	offsetBytes := make([]byte, offsetLenght)

	binary.LittleEndian.PutUint32(offsetBytes, entry)

	_, err = wal.f.Write(offsetBytes)
	if err != nil {
		return err
	}
	return nil

}

// Read a valid operation starting from the watermark
func (wal *WalDB) ReadBuffer(maxBytes int) ([]byte, error) {
	currentOffset := wal.waterMark

	_, err := wal.f.Seek(currentOffset, io.SeekStart)
	if err != nil {
		return nil, err
	}

	op := make([]byte, 1)
	_, err = wal.f.Read(op)
	if err != nil {
		return nil, err
	}

	keyLen := make([]byte, maxBytes)
	_, err = wal.f.Read(keyLen)
	if err != nil {
		return nil, err
	}

	decodedKeyLen, n := binary.Uvarint(keyLen)
	if n <= 0 {
		return nil, fmt.Errorf("Failed to decode key length")
	}

	key := make([]byte, decodedKeyLen)
	_, err = wal.f.Read(key)
	if err != nil {
		return nil, err
	}

	buffer := make([]byte, 1+maxBytes+int(decodedKeyLen))
	buffer[0] = op[0]

	// Encode key length into the buffer
	n = binary.PutUvarint(buffer[1:1+maxBytes], uint64(decodedKeyLen))
	if n <= 0 {
		return nil, fmt.Errorf("Failed to encode key length")
	}

	// Copy key into the buffer
	copy(buffer[1+maxBytes:1+maxBytes+int(decodedKeyLen)], key)

	if op[0] == byte(Set) {
		// For set operation, read and encode valLen and value
		valLen := make([]byte, maxBytes)
		_, err = wal.f.Read(valLen)
		if err != nil {
			return nil, err
		}

		decodedValLen, n := binary.Uvarint(valLen)
		if n <= 0 {
			return nil, fmt.Errorf("Failed to decode value length")
		}

		value := make([]byte, decodedValLen)
		_, err = wal.f.Read(value)
		if err != nil {
			return nil, err
		}

		valHolder := make([]byte, maxBytes+len(value))

		buffer = append(buffer, valHolder...)

		// Encode value length into the buffer
		n = binary.PutUvarint(buffer[1+maxBytes+int(decodedKeyLen):1+2*maxBytes+int(decodedKeyLen)], uint64(decodedValLen))
		if n <= 0 {
			return nil, fmt.Errorf("Failed to encode value length")
		}

		// Copy value into the buffer
		copy(buffer[1+2*maxBytes+int(decodedKeyLen):], value)
	}

	return buffer, nil
}

/*

func (wal *WalDB) FlushToDisk(maxBytes int) error {
	var buff []byte
	var err error

	for {
		temp, err := wal.ReadBuffer(maxBytes)

		if err == io.EOF {
			break
		}

		if err != nil {
			return err
		}

		buff = append(buff, temp...)

		_, err = wal.MoveWaterMark(int64(len(temp)))

		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

	}

	err = wal.sst.WriteBuffer(buff)
	if err != nil {
		return err
	}
	return nil
}*/
