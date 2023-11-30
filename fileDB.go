package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

type SSTfile interface {
	io.ReadWriteSeeker
	Get(key []byte) ([]byte, bool, error)
	WriteDB(tree *TreeNode) (int, error)
}

var KeyNotFound = errors.New("Key not found")

const (
	MaxBytes          int = 4
	MagicNumberLength     = 4
	EntryCountLength      = 4
	VersionLength         = 2
	CheckSumLength        = 4
	MagicNumber           = "MAGC"
)

var Version uint16

type ReadWriteSeekCloser interface {
	io.Reader
	io.Writer
	io.Seeker
	io.Closer
}

// SSTFile represents the structure of the SST file.
type SSTFile struct {
	memTree           *TreeNode
	file              *os.File
	magicNumberLength uint8
	entryCountLength  uint8
	versionLength     uint8
	checkSumLength    uint8
	maxBytes          uint8
	mutex             sync.RWMutex
}

// NewSSTFile creates a new SST file with the given filename.

func (sst *SSTFile) Close() error {
	return sst.file.Close()
}

func (sst *SSTFile) Open() error {
	sst.Close()
	f, err := os.OpenFile(sst.file.Name(), os.O_RDWR|os.O_CREATE, 0755)
	if err != nil {
		return err
	}

	sst.file = f

	return nil
}

func NewSSTFile(filename string, elems []Element) (*SSTFile, error) {
	file, err := os.OpenFile("sst/"+filename, os.O_CREATE|os.O_RDWR, 0755)
	defer file.Close()
	if err != nil {
		return nil, err
	}

	tree := NewTree(elems) // We suppose that elems are ordered

	sstFile := &SSTFile{
		memTree:           tree,
		file:              file,
		magicNumberLength: MagicNumberLength,
		entryCountLength:  EntryCountLength,
		versionLength:     VersionLength,
		checkSumLength:    CheckSumLength,
		maxBytes:          uint8(MaxBytes),
	}

	sstFile.WriteDB(tree)

	return sstFile, nil
}

func (sst *SSTFile) GetEntryCount() (uint32, error) {
	sst.Open()
	defer sst.Close()

	entryCountOffset := sst.magicNumberLength

	_, err := sst.file.Seek(int64(entryCountOffset), io.SeekStart)

	if err != nil {
		return 0, err
	}

	entryBytes := make([]byte, sst.entryCountLength)

	_, err = sst.file.Read(entryBytes)

	if err != nil {
		return 0, err
	}

	return binary.LittleEndian.Uint32(entryBytes), nil
}

// SetMetadata sets the metadata for the SST file.
func (sst *SSTFile) SetMetadata(magicNumberLength uint8, entryCountLength uint8, versionLength uint8, checkSumLength uint8, maxBytes uint8) {
	sst.magicNumberLength = magicNumberLength
	sst.entryCountLength = entryCountLength
	sst.versionLength = versionLength
	sst.checkSumLength = checkSumLength
	sst.maxBytes = maxBytes
}



// calculateChecksum calculates the CRC32 checksum of a buffer.

func (sst *SSTFile) readCheckSum() ([]byte, error) {
	sst.Open()
	defer sst.Close()

	sst.mutex.RLock()
	defer sst.mutex.RUnlock()

	fileSize, err := sst.file.Seek(0, io.SeekEnd)

	if err != nil {
		return nil, err
	}
	offset := fileSize - int64(sst.checkSumLength)

	_, err = sst.file.Seek(offset, io.SeekStart)

	if err != nil {
		return nil, err
	}

	buffer := make([]byte, sst.checkSumLength)
	_, err = sst.file.Read(buffer)
	if err != nil {
		return nil, err
	}
	return buffer, nil

}
func (sst *SSTFile) calculateChecksum() (uint32, error) {

	sst.Open()
	defer sst.Close()

	crc32q := crc32.MakeTable(0xD5828281)
	fileSize, err := sst.file.Seek(0, io.SeekEnd)

	if err != nil {
		return 0, err
	}
	_, err = sst.file.Seek(0, io.SeekStart)

	if err != nil {
		return 0, err
	}
	buffer := make([]byte, fileSize-int64(sst.checkSumLength))

	_, err = sst.file.Read(buffer)

	if err != nil {
		return 0, err
	}

	return crc32.Checksum(buffer, crc32q), nil
}

// ValidateChecksum validates the CRC32 checksum of the SST file.
func (sst *SSTFile) ValidateChecksum() (bool, error) {
	// Read the stored checksum from the end of the file
	sst.Open()
	defer sst.Close()

	storedChecksum, err := sst.readCheckSum()
	if err != nil {
		return false, err
	}

	// Calculate the checksum of the entire file (excluding the stored checksum)
	computedChecksum, err := sst.calculateChecksum()
	if err != nil {
		return false, err
	}

	// Compare the stored checksum with the computed checksum
	return binary.LittleEndian.Uint32(storedChecksum) == computedChecksum, nil
}

func (sst *SSTFile) isEmpty() (bool, error) {
	sst.Open()
	defer sst.Close()
	startOffset, err := sst.file.Seek(0, io.SeekStart)

	if err != nil {
		return false, err
	}
	endOffset, err := sst.file.Seek(0, io.SeekEnd)

	if err != nil {
		return false, err
	}

	return startOffset == endOffset, nil

}

func (sst *SSTFile) ReadAll() ([]Element, error) {

	offset := int(sst.magicNumberLength + 2*sst.maxBytes + sst.versionLength + sst.entryCountLength)

	// add largest key len, and smallest key len to offset

	keyLenBuffer := make([]byte, sst.maxBytes)

	sst.Open()

	if _, err := sst.file.Seek(int64(sst.magicNumberLength+sst.entryCountLength), io.SeekStart); err != nil {

		return nil, err
	}

	if _, err := sst.file.Read(keyLenBuffer); err != nil {

		return nil, err
	}

	keyLen := binary.LittleEndian.Uint32(keyLenBuffer)

	offset += int(keyLen)

	sst.file.Seek(int64(sst.magicNumberLength+sst.entryCountLength+sst.maxBytes+uint8(keyLen)), io.SeekStart)

	if _, err := sst.file.Read(keyLenBuffer); err != nil {

		return nil, err
	}

	keyLen = binary.LittleEndian.Uint32(keyLenBuffer)

	offset += int(keyLen)

	entryCount, err := sst.GetEntryCount()
	if err != nil {
		return nil, err
	}

	var elems = make([]Element, entryCount)

	for i := 0; i < int(entryCount); i++ {
		buf, op, key, value, err := sst.ReadBuffer(int64(offset))

		if err != nil {
			return nil, err
		}

		elems[i] = Element{
			Key:   key,
			Value: value,
			Op:    op,
		}
		offset += len(buf)
	}

	return elems, nil
}

// ReadBuffer reads a buffer from the SST file.
func (sst *SSTFile) ReadBuffer(offset int64) ([]byte, Operation, []byte, []byte, error) {

	sst.mutex.RLock()
	defer sst.mutex.RUnlock()

	maxBytes := sst.maxBytes

	ok, err := sst.ValidateChecksum()
	if err != nil {
		return nil, NonDefined, nil, nil, err
	}

	if !ok {
		return nil, NonDefined, nil, nil, fmt.Errorf("File is compromised !! Different checkSum values")
	}

	empty, err := sst.isEmpty()
	if empty {
		return nil, NonDefined, nil, nil, fmt.Errorf("Tried to read from an empty file")
	}

	sst.Open()
	defer sst.Close()

	fileSize, err := sst.file.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, NonDefined, nil, nil, err

	}

	endOffset := fileSize - int64(sst.checkSumLength)

	if offset >= endOffset {
		return nil, NonDefined, nil, nil, fmt.Errorf("Offset is at or after the last checkSum bytes of the file")
	}

	currentOffset := offset

	_, err = sst.file.Seek(currentOffset, io.SeekStart)
	if err != nil {
		return nil, NonDefined, nil, nil, err
	}

	op := make([]byte, 1)
	_, err = sst.file.Read(op)
	if err != nil {
		return nil, NonDefined, nil, nil, err
	}

	keyLen := make([]byte, maxBytes)
	_, err = sst.file.Read(keyLen)
	if err != nil {
		return nil, NonDefined, nil, nil, err
	}

	decodedKeyLen, n := binary.Uvarint(keyLen)
	if n <= 0 {
		return nil, NonDefined, nil, nil, fmt.Errorf("Failed to decode key length")
	}

	key := make([]byte, decodedKeyLen)
	_, err = sst.file.Read(key)
	if err != nil {
		return nil, NonDefined, nil, nil, err
	}

	buffer := make([]byte, 1+int(maxBytes)+int(decodedKeyLen))
	buffer[0] = op[0]

	// Encode key length into the buffer
	n = binary.PutUvarint(buffer[1:1+maxBytes], uint64(decodedKeyLen))
	if n <= 0 {
		return nil, NonDefined, nil, nil, fmt.Errorf("Failed to encode key length")
	}

	// Copy key into the buffer
	copy(buffer[1+maxBytes:1+int(maxBytes)+int(decodedKeyLen)], key)

	if op[0] == byte(Set) {
		// For set operation, read and encode valLen and value
		valLen := make([]byte, maxBytes)
		_, err = sst.file.Read(valLen)
		if err != nil {
			return nil, NonDefined, nil, nil, err
		}

		decodedValLen, n := binary.Uvarint(valLen)
		if n <= 0 {
			return nil, NonDefined, nil, nil, fmt.Errorf("Failed to decode value length")
		}

		value := make([]byte, decodedValLen)
		_, err = sst.file.Read(value)
		if err != nil {
			return nil, NonDefined, nil, nil, err
		}

		valHolder := make([]byte, int(maxBytes)+len(value))

		buffer = append(buffer, valHolder...)

		// Encode value length into the buffer
		n = binary.PutUvarint(buffer[1+int(maxBytes)+int(decodedKeyLen):1+2*int(maxBytes)+int(decodedKeyLen)], uint64(decodedValLen))
		if n <= 0 {
			return nil, NonDefined, nil, nil, fmt.Errorf("Failed to encode value length")
		}

		// Copy value into the buffer
		copy(buffer[1+2*int(maxBytes)+int(decodedKeyLen):], value)

		return buffer, Set, key, value, nil
	}
	return buffer, Del, key, nil, nil

}

func (sst *SSTFile) GetSmallestKey() ([]byte, error) {

	sst.Open()
	defer sst.Close()

	// add largest key len, and smallest key len

	keyLenBuffer := make([]byte, sst.maxBytes)

	if _, err := sst.file.Seek(int64(sst.magicNumberLength+sst.entryCountLength), io.SeekStart); err != nil {
		return nil, err
	}

	if _, err := sst.file.Read(keyLenBuffer); err != nil {
		return nil, err
	}

	keyLen := binary.LittleEndian.Uint32(keyLenBuffer)

	smallestKey := make([]byte, keyLen)

	offset := sst.magicNumberLength + sst.entryCountLength + sst.maxBytes

	if _, err := sst.file.Seek(int64(offset), io.SeekStart); err != nil {
		return nil, err
	}

	if _, err := sst.file.Read(smallestKey); err != nil {
		return nil, err
	}

	return smallestKey, nil
}

func (sst *SSTFile) GetLargestKey() ([]byte, error) {

	smallestKey, err := sst.GetSmallestKey()
	if err != nil {

		return nil, err
	}

	offset := int(sst.magicNumberLength+sst.entryCountLength+sst.maxBytes) + len(smallestKey)

	sst.Open()
	defer sst.Close()

	if _, err := sst.file.Seek(int64(offset), io.SeekStart); err != nil {

		return nil, err
	}
	keyLenBuffer := make([]byte, sst.maxBytes)
	if _, err := sst.file.Read(keyLenBuffer); err != nil {
		return nil, err
	}
	keyLen := binary.LittleEndian.Uint32(keyLenBuffer)

	largestKey := make([]byte, keyLen)

	offset += int(sst.maxBytes)

	if _, err := sst.file.Seek(int64(offset), io.SeekStart); err != nil {

		return nil, err
	}

	if _, err := sst.file.Read(largestKey); err != nil {
		return nil, err
	}

	return largestKey, nil

}

func (sst *SSTFile) Get(key []byte) ([]byte, bool, error) {

	sst.Open()
	defer sst.Close()

	smallestKey, err := sst.GetSmallestKey()

	if err != nil {
		return nil, false, err
	}

	largestKey, err := sst.GetLargestKey()

	if err != nil {
		return nil, false, err
	}

	if bytes.Compare(key, smallestKey) < 0 || bytes.Compare(key, largestKey) > 0 {
		return nil, false, KeyNotFound
	}

	// key in range

	// construct a memDBtree to use later if we search in the same sst file

	if sst.memTree == nil || sst.memTree.Size < 1 {
		elems, err := sst.ReadAll()
		if err != nil {
			return nil, false, err
		}

		sst.memTree = NewTree(elems)

	}

	val, err := sst.memTree.Get(key)
	if err != nil {
		if err == errKeyDeleted {
			return nil, true, errKeyDeleted
		} else {
			return nil, false, KeyNotFound
		}

	}
	return val, false, nil
}



// Writes a file with a number of entry counts, and meta data
func (sst *SSTFile) WriteDB(memDBTree *TreeNode) (int, error) {

	sst.Open()
	defer sst.Close()

	if memDBTree == nil || memDBTree.Size == 0 {
		return 0, nil
	}

	elems := memDBTree.Traverse()

	entryCount := memDBTree.Size

	smallestKey := elems[0]

	largestKey := elems[entryCount-1]

	if _, err := sst.file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}

	if _, err := sst.file.Write([]byte(MagicNumber)); err != nil {
		return 0, errors.New("Failed to write Magic number")
	}

	buf := make([]byte, sst.entryCountLength)

	binary.LittleEndian.PutUint32(buf, uint32(entryCount))

	if _, err := sst.file.Write(buf); err != nil {
		return 0, errors.New("Failed to write Entry count ")
	}

	smallestKeyLenBuffer := make([]byte, sst.maxBytes)

	binary.LittleEndian.PutUint32(smallestKeyLenBuffer, uint32(len(smallestKey.Key)))

	if _, err := sst.file.Write(smallestKeyLenBuffer); err != nil {
		return 0, errors.New("Failed to write smallest key len")
	}

	if _, err := sst.file.Write(smallestKey.Key); err != nil {
		return 0, errors.New("Failed to write smallest key")
	}

	largestKeyLenBuffer := make([]byte, sst.maxBytes)

	binary.LittleEndian.PutUint32(largestKeyLenBuffer, uint32(len(largestKey.Key)))

	if _, err := sst.file.Write(largestKeyLenBuffer); err != nil {
		return 0, errors.New("Failed to write largest key len")
	}

	if _, err := sst.file.Write(largestKey.Key); err != nil {
		return 0, errors.New("Failed to write largest key")
	}

	versionBuf := make([]byte, sst.versionLength)

	binary.LittleEndian.PutUint16(versionBuf, Version)

	if _, err := sst.file.Write(versionBuf); err != nil {
		return 0, errors.New("Failed to write version")
	}

	var buffer []byte

	for i := range elems {

		temp, err := encode(elems[i].Op, elems[i].Key, elems[i].Value, int(sst.maxBytes))
		if err != nil {
			return i + 1, err
		}
		buffer = append(buffer, temp...)

	}

	sst.file.Write(buffer)

	checkSumHolder := make([]byte, sst.checkSumLength)

	if _, err := sst.file.Write(checkSumHolder); err != nil {
		return entryCount, err
	}

	checkSum, err := sst.calculateChecksum()

	if err != nil {
		return entryCount, err
	}
	binary.LittleEndian.PutUint32(checkSumHolder, checkSum)

	sst.Open()

	sst.file.Seek(-int64(sst.checkSumLength), io.SeekEnd)
	if _, err := sst.file.Write(checkSumHolder); err != nil {
		return entryCount, errors.New("Failed to encode checkSum")
	}
	return entryCount, nil
}


