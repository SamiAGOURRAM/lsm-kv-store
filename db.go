package main

type DB interface {
	Get(key []byte) ([]byte, error)
	Set(key []byte) ([]byte, error)
	Del(key []byte) ([]byte, error)
}


