package main

import (
	"bytes"
	"log"
	"testing"
)

func TestGetDel(t *testing.T) {

	lsm := NewLSMTree(5, "wal.log", "sst")
	lsm.Set([]byte("sami"), []byte("Agourram"))

	val, _ := lsm.Get([]byte("sami"))

	if !bytes.Equal(val, []byte("Agourram")) {
		t.Errorf("get Doesn't work")
	}

	lsm.Del([]byte("sami"))

	log.Println(lsm.tree.Traverse())

	val, err := lsm.Get([]byte("sami"))

	if err == nil {
		t.Error("key should not be found")
	}

	if !bytes.Equal(val, nil) {
		log.Println(val)
		t.Errorf("Del Doesn't work")
	}

	lsm.Set([]byte("Samia"), []byte("notAg"))

}

func TestFlushToDisk(t *testing.T) {
	tree := NewLSMTree(2, "wal.log", "sst")

	tree.Set([]byte("samosh"), []byte("drama"))
	tree.Set([]byte("sami"), []byte("drama"))

	val, err := tree.Get([]byte("sami"))

	if err != nil {
		t.Error(err.Error())
	}

	log.Println(val)
}

func TestBuildSST_(t *testing.T) {
	sst, err := buildSST("sst_1")

	if err != nil {
		t.Error(err.Error())
	}

	val, _, err := sst.Get([]byte("sami"))

	if err != nil {
		t.Error(err.Error())
	}

	log.Println(val)
}

func TestFileNames(t *testing.T) {

	names, err := getFileNames("sst")

	if err != nil {
		t.Error(err.Error())
	}

	for _, name := range names {
		log.Println(name)
	}
}

func TestGetfromSST(t *testing.T) {
	sst := NewLSMTree(10, "wal.log", "sst")

	val, err := sst.Get([]byte("sami"))

	if err != nil {
		t.Error(err.Error())
	}

	log.Println("---------------------")

	log.Println("Value stored in sst file : ", val)

}

func TestGetMultipleFiles(t *testing.T) {
	lsm := NewLSMTree(2, "wal.log", "sst")

	lsm.Set([]byte("Another file"), []byte("value1"))

	lsm.Set([]byte("the same file"), []byte("value2"))

	log.Println("Getting keyS from 2 different files")

	val, err := lsm.Get([]byte("sami"))

	if err != nil {
		t.Error(err.Error())
	}
	log.Println("value of 'sami' : ", val)

	val, err = lsm.Get([]byte("the same file"))

	if err != nil {
		t.Error(err.Error())
	}
	log.Println("value of 'the same file' : ", val)

	val, err = lsm.Get([]byte("Another file"))

	if err != nil {
		t.Error(err.Error())
	}
	log.Println("value of 'Another file': ", val)

}

func TestCompaction(t *testing.T) {

	lsm := NewLSMTree(4, "wal.log", "sst")

	if sst, err := lsm.compact("sst_1", "sst_2"); sst == nil || err != nil {
		t.Error("Compacting failed")
	}
}

func TestValidateCheckSum(t *testing.T) {

	sst, err := NewSSTFile("sst_1", []Element{})

	if err != nil {
		t.Error("Error in creating sst file")
	}
	ok, _ := sst.ValidateChecksum()
	if !ok {
		t.Error("Checksum not valid")
	}
}
