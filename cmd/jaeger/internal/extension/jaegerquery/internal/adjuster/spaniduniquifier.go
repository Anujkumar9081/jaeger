// Copyright (c) 2019 The Jaeger Authors.
// Copyright (c) 2017 Uber Technologies, Inc.
// SPDX-License-Identifier: Apache-2.0

package adjuster

import (
	"errors"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/jaegertracing/jaeger/internal/jptrace"
	"github.com/jaegertracing/jaeger/internal/telemetry/otelsemconv"
)

var errTooManySpans = errors.New("cannot assign unique span ID, too many spans in the trace")

// DeduplicateClientServerSpanIDs returns an adjuster that changes span ids for server
// spans (i.e. spans with tag: span.kind == server) if there is another
// client span that shares the same span ID. This is needed to deal with
// Zipkin-style clients that reuse the same span ID for both client and server
// side of an RPC call. Jaeger UI expects all spans to have unique IDs.
//
// Any issues encountered during adjustment are recorded as warnings in the
// span.
func DeduplicateClientServerSpanIDs() Adjuster {
	return Func(func(traces ptrace.Traces) {
		adjuster := spanIDDeduper{
			clientResourceByID: make(map[pcommon.SpanID]int),
			maxUsedID:          pcommon.NewSpanIDEmpty(),
		}
		adjuster.adjust(traces)
	})
}

type spanIDDeduper struct {
	// Each used ID maps to its client resource index, or -1 if it has no client.
	clientResourceByID map[pcommon.SpanID]int
	maxUsedID          pcommon.SpanID
}

func (d *spanIDDeduper) adjust(traces ptrace.Traces) {
	d.groupSpansByID(traces)
	d.uniquifyServerSpanIDs(traces)
}

// groupSpansByID records every span ID in the trace and its client resource, if any.
func (d *spanIDDeduper) groupSpansByID(traces ptrace.Traces) {
	resourceSpans := traces.ResourceSpans()
	for i := 0; i < resourceSpans.Len(); i++ {
		rs := resourceSpans.At(i)
		scopeSpans := rs.ScopeSpans()
		for j := 0; j < scopeSpans.Len(); j++ {
			ss := scopeSpans.At(j)
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				span := spans.At(k)
				spanID := span.SpanID()
				if span.Kind() == ptrace.SpanKindClient {
					d.clientResourceByID[spanID] = i
				} else if _, used := d.clientResourceByID[spanID]; !used {
					d.clientResourceByID[spanID] = -1
				}
			}
		}
	}
}

type serverReplacement struct {
	id            pcommon.SpanID
	clientService string
}

func serviceName(rs ptrace.ResourceSpans) string {
	if name, ok := rs.Resource().Attributes().Get(otelsemconv.ServiceNameKey); ok {
		return name.Str()
	}
	return ""
}

func (d *spanIDDeduper) uniquifyServerSpanIDs(traces ptrace.Traces) {
	replacements := make(map[pcommon.SpanID]serverReplacement)
	resourceSpans := traces.ResourceSpans()
	for i := 0; i < resourceSpans.Len(); i++ {
		rs := resourceSpans.At(i)
		scopeSpans := rs.ScopeSpans()
		for j := 0; j < scopeSpans.Len(); j++ {
			ss := scopeSpans.At(j)
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				span := spans.At(k)
				if span.Kind() != ptrace.SpanKindServer {
					continue
				}
				clientIndex := d.clientResourceByID[span.SpanID()]
				if clientIndex < 0 {
					continue
				}
				newID, err := d.makeUniqueSpanID()
				if err != nil {
					jptrace.AddWarnings(span, err.Error())
					continue
				}
				replacement := serverReplacement{id: newID}
				clientService := serviceName(resourceSpans.At(clientIndex))
				if serverService := serviceName(rs); serverService != "" && serverService != clientService {
					replacement.clientService = clientService
				}
				replacements[span.SpanID()] = replacement
				span.SetParentSpanID(span.SpanID()) // previously shared ID is the new parent
				span.SetSpanID(newID)
			}
		}
	}
	if len(replacements) > 0 {
		d.swapParentIDs(traces, replacements)
	}
}

// swapParentIDs corrects ParentSpanID of all spans that are children of the server
// spans whose IDs we made unique.
func (*spanIDDeduper) swapParentIDs(
	traces ptrace.Traces,
	replacements map[pcommon.SpanID]serverReplacement,
) {
	resourceSpans := traces.ResourceSpans()
	for i := 0; i < resourceSpans.Len(); i++ {
		rs := resourceSpans.At(i)
		service := serviceName(rs)
		scopeSpans := rs.ScopeSpans()
		for j := 0; j < scopeSpans.Len(); j++ {
			ss := scopeSpans.At(j)
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				span := spans.At(k)
				parent, ok := replacements[span.ParentSpanID()]
				if !ok || span.SpanID() == parent.id {
					continue
				}
				// Keep a child on the client only when its service distinguishes the two sides.
				if service != "" && service == parent.clientService {
					continue
				}
				span.SetParentSpanID(parent.id)
			}
		}
	}
}

// makeUniqueSpanID returns a new ID that is not used in the trace,
// or an error if such ID cannot be generated, which is unlikely,
// given that the whole space of span IDs is 2^64.
func (d *spanIDDeduper) makeUniqueSpanID() (pcommon.SpanID, error) {
	id := incrementSpanID(d.maxUsedID)
	for id != pcommon.NewSpanIDEmpty() {
		if _, exists := d.clientResourceByID[id]; !exists {
			d.maxUsedID = id
			return id, nil
		}
		id = incrementSpanID(id)
	}
	return pcommon.NewSpanIDEmpty(), errTooManySpans
}

func incrementSpanID(spanID pcommon.SpanID) pcommon.SpanID {
	newID := spanID
	for i := len(newID) - 1; i >= 0; i-- {
		newID[i]++
		if newID[i] != 0 {
			break
		}
	}
	return newID
}
