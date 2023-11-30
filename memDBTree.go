package main

import (
	"bytes"
	"errors"
	"fmt"
)

type Operation byte

const (
	Del Operation = iota
	Set
	NonDefined
)

type Element struct {
	Key   []byte
	Value []byte
	Op    Operation // If deleted this means that the value is still Set
}

var errKeyDeleted = errors.New("Key deleted")

type TreeNode struct {
	Elem  Element
	Left  *TreeNode
	Right *TreeNode
	Size  int
}

// NewTree accepts a sorted element slice and returns a binary tree representation.
func NewTree(elems []Element) *TreeNode {
	size := len(elems)
	if size == 0 {
		return nil
	}
	root := &TreeNode{
		Elem: elems[size/2],
		Left: NewTree(elems[0 : size/2]),
		Size: size,
	}
	if rightIndex := size/2 + 1; rightIndex < size {
		root.Right = NewTree(elems[rightIndex:size])
	}
	return root
}

func Upsert(tree **TreeNode, elem Element) {
	if *tree == nil {
		*tree = &TreeNode{Elem: elem, Size: 1}
	} else if bytes.Compare(elem.Key, (*tree).Elem.Key) < 0 {
		Upsert(&((*tree).Left), elem)
		(*tree).Size++
	} else if bytes.Compare(elem.Key, (*tree).Elem.Key) > 0 {
		Upsert(&((*tree).Right), elem)
		(*tree).Size++
	} else {
		(*tree).Elem.Value = elem.Value
		(*tree).Elem.Op = elem.Op

	}
}

func (tree *TreeNode) Find(key []byte) (Element, error) {
	if tree == nil {
		// Not found.
		return Element{}, fmt.Errorf("key %s not found", key)

	} else if bytes.Compare(tree.Elem.Key, key) == 0 {
		return tree.Elem, nil
	}
	if bytes.Compare(key, tree.Elem.Key) <= 0 {
		return tree.Left.Find(key)
	} else {
		return tree.Right.Find(key)
	}
}

// Traverse returns all the elements in key order.

func (tree *TreeNode) Traverse() []Element {
	var elems []Element
	if tree == nil {
		return elems
	}
	left := tree.Left.Traverse()
	right := tree.Right.Traverse()
	elems = append(elems, left...)
	elems = append(elems, tree.Elem)
	return append(elems, right...)
}

func (tree *TreeNode) JustSmallerOrEqual(key []byte) (Element, error) {
	if tree == nil {
		return Element{}, fmt.Errorf("key %s is smaller than any key in the tree", key)
	}
	current := tree.Elem
	if bytes.Compare(current.Key, key) <= 0 {
		right, err := tree.Right.JustSmallerOrEqual(key)
		if err == nil && bytes.Compare(current.Key, right.Key) < 0 {
			current = right
		}
	} else {
		left, err := tree.Left.JustSmallerOrEqual(key)
		if err != nil {
			return Element{}, err
		}
		current = left
	}
	return current, nil
}

func (tree *TreeNode) JustLarger(key []byte) (Element, error) {
	if tree == nil {
		return Element{}, fmt.Errorf("key %s is larger than any key in the tree", key)
	}
	current := tree.Elem
	if bytes.Compare(current.Key, key) > 0 {
		left, err := tree.Left.JustLarger(key)
		if err == nil && bytes.Compare(current.Key, left.Key) > 0 {
			current = left
		}
	} else {
		right, err := tree.Right.JustLarger(key)
		if err != nil {
			return Element{}, err
		}
		current = right
	}
	return current, nil
}

func (tree *TreeNode) Get(key []byte) ([]byte, error) {
	elem, err := tree.Find(key)

	if err != nil {
		return nil, err // Not found
	}
	if elem.Op == Del {
		return nil, errKeyDeleted // key deleted
	}
	return elem.Value, nil
}

func (tree *TreeNode) Set(key, value []byte) []byte {
	elem := Element{
		Key:   key,
		Value: value,
		Op:    Set,
	}

	Upsert(&tree, elem)
	return elem.Value
}

func (tree *TreeNode) Del(key []byte) ([]byte, error) {

	val, err := tree.Get(key)

	if err != nil {
		return nil, err
	}

	Upsert(&tree, Element{
		Key:   key,
		Value: nil,
		Op:    Del,
	})

	return val, nil

}
