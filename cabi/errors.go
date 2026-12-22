package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import "unsafe"

func unsafePtr(p *C.uint8_t) unsafe.Pointer {
	return unsafe.Pointer(p)
}

//export treedb_free_bytes
func treedb_free_bytes(ptr *C.uint8_t, _ C.size_t) {
	if ptr != nil {
		C.free(unsafe.Pointer(ptr))
	}
}

//export treedb_free_string
func treedb_free_string(s *C.char) {
	if s != nil {
		C.free(unsafe.Pointer(s))
	}
}
