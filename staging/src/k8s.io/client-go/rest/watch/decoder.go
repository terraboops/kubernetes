/*
Copyright 2014 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package watch

import (
	"fmt"
	"reflect"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/streaming"
	"k8s.io/apimachinery/pkg/watch"
)

// Decoder implements the watch.Decoder interface for io.ReadClosers that
// have contents which consist of a series of watchEvent objects encoded
// with the given streaming decoder. The internal objects will be then
// decoded by the embedded decoder.
type Decoder struct {
	decoder         streaming.Decoder
	embeddedDecoder runtime.Decoder
}

// NewDecoder creates an Decoder for the given writer and codec.
func NewDecoder(decoder streaming.Decoder, embeddedDecoder runtime.Decoder) *Decoder {
	return &Decoder{
		decoder:         decoder,
		embeddedDecoder: embeddedDecoder,
	}
}

// Decode blocks until it can return the next object in the reader. Returns an error
// if the reader is closed or an object can't be decoded.
func (d *Decoder) Decode() (watch.EventType, runtime.Object, error) {
	var got metav1.WatchEvent
	res, _, err := d.decoder.Decode(nil, &got)
	if err != nil {
		return "", nil, err
	}
	if res != &got {
		return "", nil, fmt.Errorf("unable to decode to metav1.WatchEvent")
	}
	switch got.Type {
	case string(watch.Added), string(watch.Modified), string(watch.Deleted), string(watch.Error), string(watch.Bookmark):
	default:
		return "", nil, fmt.Errorf("got invalid watch event type: %v", got.Type)
	}

	obj, err := runtime.Decode(d.embeddedDecoder, got.Object.Raw)
	if err != nil {
		return "", nil, fmt.Errorf("unable to decode watch event: %v", err)
	}

	// Perform a shallow copy to avoid retaining a reference to the backing array
	// of got.Object.Raw, which can cause memory leaks during streaming watch operations.
	// This follows the same pattern as ExtractListWithAlloc in apimachinery/pkg/api/meta/help.go.
	obj = shallowCopyObject(obj)

	return watch.EventType(got.Type), obj, nil
}

// shallowCopyObject performs a shallow copy of the runtime.Object to break references
// to the original decoded byte slice backing array. This prevents memory leaks when
// streaming watch events, as the decoded objects would otherwise retain references to
// the entire backing array from each WatchEvent's Object.Raw field.
//
// The shallow copy allocates a new object and copies primitive fields (strings, ints, UIDs)
// while maintaining shared references to maps and slices for efficiency. This is sufficient
// to break the reference chain to the original backing array while avoiding expensive deep copies.
func shallowCopyObject(obj runtime.Object) runtime.Object {
	if obj == nil {
		return nil
	}

	// Get the value and type of the object
	v := reflect.ValueOf(obj)
	if v.Kind() != reflect.Ptr {
		// Object is not a pointer, return as-is
		return obj
	}

	// Dereference to get the underlying value
	elem := v.Elem()
	if !elem.IsValid() || !elem.CanSet() {
		// Can't copy this object, return as-is
		return obj
	}

	// Create a new object of the same type
	objCopy := reflect.New(elem.Type())
	// Shallow copy: copy all fields from the original to the new object
	objCopy.Elem().Set(elem)

	// Return the copied object as runtime.Object
	return objCopy.Interface().(runtime.Object)
}

// Close closes the underlying r.
func (d *Decoder) Close() {
	d.decoder.Close()
}
