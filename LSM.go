package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"sort"
	"sync"
)

type LSMTree struct {
	// Read write lock to control access to the in-memory tree.
	rwm            sync.RWMutex
	tree           *TreeNode
	treeInFlush    *TreeNode
	flushThreshold int
	// Read write lock to control access to the disk files.
	drwm         sync.RWMutex
	sstFiles     []*SSTFile
	wal          *WalDB
	wrwm         sync.RWMutex
	sstFileNames []string
	sstDirectory string
}

const filenamePrefix = "sst_"

func getFileNames(directoryName string) ([]string, error) {
	// Read files from the specified directory
	files, err := os.ReadDir(directoryName)
	if err != nil {
		return nil, err
	}

	if len(files) == 0 {
		return nil, nil
	}
	// Sort files based on modification time in descending order
	sort.Slice(files, func(i, j int) bool {
		infoI, err := files[i].Info()
		if err != nil {
			return false
		}

		infoJ, err := files[j].Info()
		if err != nil {
			return false
		}

		return infoI.ModTime().After(infoJ.ModTime())
	})

	// Extract file names
	var fileNames []string
	for _, file := range files {
		fileNames = append([]string{file.Name()}, fileNames...)
	}

	return fileNames, nil
}

func NewLSMTree(flushThreshold int, walFileName string, sstDirectory string) *LSMTree {
	t := &LSMTree{flushThreshold: flushThreshold,
		sstDirectory: sstDirectory}

	fileNames, err := getFileNames(sstDirectory)

	if err != nil {
		panic("Error occured while fetching sst files")
	}
	t.tree = NewTree([]Element{})

	t.sstFileNames = fileNames

	t.wal = NewWAL(math.MaxUint32, walFileName)

	if !t.wal.isEmpty() {
		// recovery

		for {
			buffer, err := t.wal.ReadBuffer(MaxBytes)
			if err != nil {
				break
			}

			op := buffer[0]
			keyLen := buffer[1 : 1+MaxBytes]
			n := binary.LittleEndian.Uint32(keyLen)
			key := buffer[1+MaxBytes : 1+MaxBytes+int(n)]

			if op == byte(Set) {
				valLen := buffer[1+MaxBytes+int(n) : 1+MaxBytes+int(n)+MaxBytes]
				n1 := binary.LittleEndian.Uint32(valLen)
				value := buffer[1+MaxBytes+int(n)+MaxBytes : 1+MaxBytes+int(n)+MaxBytes+int(n1)]
				t.Set(key, value)
			} else if op == byte(Del) {
				t.Del(key)
			}
		}

	}
	return t

}

func (t *LSMTree) Set(key []byte, value []byte) error {
	if t.tree == nil {
		Upsert(&t.tree, Element{Key: key, Value: value, Op: Set})
	}
	err := t.Put(key, value, Set)
	if err != nil {
		return err
	}
	return nil
}

func (t *LSMTree) Del(key []byte) error {
	err := t.Put(key, nil, Del)
	if err != nil {
		return err
	}
	return nil
}

func (t *LSMTree) Put(key []byte, value []byte, op Operation) error {

	if t.tree == nil {
		Upsert(&t.tree, Element{Key: key, Value: value, Op: op})
	}

	t.rwm.Lock()

	if op == Set {
		t.tree.Set(key, value)
	} else {
		_, err := t.tree.Del(key)
		if err != nil {
			return err
		}
	}

	t.rwm.Unlock()

	// write operation in wal
	// To improve : use channel to get the return value of the writing to wal if it is an error panic

	t.wrwm.Lock()
	go t.wal.WriteOp(op, key, value, MaxBytes)
	t.wrwm.Unlock()

	if t.tree.Size >= t.flushThreshold && t.treeInFlush == nil {
		// Trigger flush.
		log.Printf("triggering flush %v", t.tree.Traverse())

		//
		t.treeInFlush = t.tree
		t.flush()
		walEnd, _ := t.wal.f.Seek(0, io.SeekEnd)
		t.wal.MoveWaterMark(walEnd)
	}

	filenames, _ := getFileNames("sst")

	//Taking 4 as a maximum number of sst files

	if len(filenames) > 4 {

		t.compact(filenames[0], filenames[1])

		os.Remove("sst/" + filenames[0])
		os.Remove("sst/" + filenames[1])

	}
	return nil
}

func buildSST(filename string) (*SSTFile, error) {

	file, err := os.OpenFile("sst/"+filename, os.O_RDONLY, 0755)
	if err != nil {
		return nil, err
	}

	MagicNumberBuffer := make([]byte, MagicNumberLength)

	file.Seek(0, io.SeekStart)

	if _, err := file.Read(MagicNumberBuffer); err != nil {
		return nil, err
	}

	if !bytes.Equal(MagicNumberBuffer, []byte(MagicNumber)) {
		return nil, errors.New("Invalid file")
	}

	sst, err := NewSSTFile(filename, []Element{})

	if err != nil {
		return nil, err
	}

	elems, err := sst.ReadAll()

	if err != nil {
		return nil, err
	}

	sst.memTree = NewTree(elems)

	if err != nil {
		return nil, err
	}
	return sst, nil
}

func (t *LSMTree) Get(key []byte) ([]byte, error) {

	t.rwm.RLock()
	if e, err := t.tree.Get(key); err == nil {
		t.rwm.RUnlock()
		return e, nil
	}
	if e, err := t.treeInFlush.Get(key); err == nil {
		t.rwm.RUnlock()
		return e, nil
	}
	t.rwm.RUnlock()

	if len(t.sstFileNames) == 0 {
		return nil, errors.New("Key not found")
	}
	// The key is not in memory. Search in SST files.
	t.drwm.RLock()
	defer t.drwm.RUnlock()

	var val []byte

	for i := range t.sstFiles {

		val, deleted, err := t.sstFiles[i].Get(key)

		if err == errKeyDeleted || deleted {
			return nil, KeyNotFound
		} else if err == KeyNotFound {
			continue
		}
		if err != nil {
			return nil, err
		}

		if val != nil {
			return val, nil
		}
	}

	// Not found in the sst already built , build old ssts ones that are already built are the newer ones

	t.sstFileNames, _ = getFileNames(t.sstDirectory)

	// we skip building sst object that are already built
	var filename string
	for i := 0; i < len(t.sstFileNames); i++ {
		filename = t.sstFileNames[i]
		sst, err := buildSST(filename)

		if err != nil {
			break

		}
		t.sstFiles = append(t.sstFiles, sst)

		val, deleted, err := sst.Get(key)

		if err == errKeyDeleted || deleted {
			return nil, KeyNotFound
		} else if err == KeyNotFound {
			continue
		}

		if err != nil {
			return nil, err
		}
		return val, nil

	}

	return val, nil
}

func (t *LSMTree) flush() {

	newFileName := filenamePrefix + fmt.Sprint(len(t.sstFileNames)+1)

	file, err := NewSSTFile(newFileName, t.tree.Traverse())

	if err != nil {
		panic(err.Error())
	}
	// Put the disk file in the list.
	t.drwm.Lock()
	t.sstFiles = append([]*SSTFile{file}, t.sstFiles...)
	t.sstFileNames = append([]string{newFileName}, t.sstFileNames...)
	t.drwm.Unlock()

	t.rwm.Lock()
	t.treeInFlush = nil
	t.rwm.Unlock()

	t.sstFileNames = t.sstFileNames[1:]
	t.sstFiles = append([]*SSTFile{file}, t.sstFiles...)

}

func (lsm *LSMTree) compact(f1, f2 string) (*SSTFile, error) {

	log.Printf("Triggering compaction of files : %s | %s", f1, f2)

	// f1 is older than f2

	sst1, err := buildSST(f1)

	if err != nil {
		return nil, err
	}

	sst2, err := buildSST(f2)

	if err != nil {
		return nil, err
	}

	elems1, _ := sst1.ReadAll()
	elems2, _ := sst2.ReadAll()

	log.Printf("compacting d1: %v; d2: %v", elems1, elems2)
	size := min(len(elems1), len(elems2))
	var newElems []Element
	var i1, i2 int
	for i1 < size && i2 < size {
		e1 := elems1[i1]
		e2 := elems2[i2]
		if bytes.Compare(e1.Key, e2.Key) < 0 {
			newElems = append(newElems, e1)
			i1++
		} else if bytes.Compare(e1.Key, e2.Key) > 0 {
			newElems = append(newElems, e2)
			i2++
		} else {
			// f1 is assumed to be older than f2.
			newElems = append(newElems, e2)
			i1++
			i2++
		}
	}

	newElems = append(newElems, elems1[i1:len(elems1)]...)
	newElems = append(newElems, elems2[i2:len(elems2)]...)

	newSST, err := NewSSTFile("sst_"+fmt.Sprint(len(lsm.sstFileNames))+"_Compacted", newElems)
	if err != nil {
		return nil, err
	}

	sst1.Close()
	sst2.Close()
	return newSST, nil
}

func min(i, j int) int {
	if i < j {
		return i
	}
	return j
}
