package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

func encode(op Operation, key []byte, value []byte, maxBytes int) ([]byte, error) {
	maxLength := maxBytes * 8
	maxValue := int(math.Pow(2, float64(maxLength))) - 1

	keyLen := len(key)
	valueLen := len(value)

	// Ensure key and value lengths fit within maxBytes
	if keyLen > maxValue {
		return nil, errors.New(fmt.Sprintf("Key length is larger than the maximum length allowed of : %d Bytes", maxBytes))
	}
	if valueLen > maxValue {
		return nil, errors.New(fmt.Sprintf("Value length is larger than the maximum length allowed of : %d Bytes", maxBytes))
	}

	// Calculate the total length needed for the buffer
	totalLength := 1 + maxBytes + keyLen + maxBytes + valueLen

	if op == Del {
		totalLength = 1 + maxBytes + keyLen

	}
	buffer := make([]byte, totalLength)
	buffer[0] = byte(op)

	//Encoding the length and putting it in the buffer
	if n1 := binary.PutUvarint(buffer[1:1+maxBytes], uint64(keyLen)); n1 < 1 {
		return nil, errors.New("Failed to encode key length")
	}

	// Decoding the bytes back to the original integer
	//decodedNum, bytesRead := binary.Uvarint(buf[1: 1+MaxBytes])

	copy(buffer[1+maxBytes:1+maxBytes+keyLen], key)

	if valueLen != 0 {
		if n2 := binary.PutUvarint(buffer[1+maxBytes+keyLen:1+maxBytes+keyLen+maxBytes], uint64(valueLen)); n2 < 1 {
			return nil, errors.New("Failed to encode value length")
		}

		copy(buffer[1+2*maxBytes+keyLen:], value)

	}

	return buffer, nil
}
