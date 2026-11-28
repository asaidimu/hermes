package pipeline

import (
	"context"
	"encoding/json"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/extension"
)

// BlobRefsInEntries returns the distinct payload references recorded in a
// set of action-log entries (spec PE-G4 retention cleanup). Attributes are
// deliberately ignored: only recorded state deltas own payloads.
func BlobRefsInEntries(entries []actionlog.Entry) []extension.BlobRef {
	seen := make(map[string]bool)
	var refs []extension.BlobRef
	add := func(ref extension.BlobRef) {
		if ref.Ref == "" || seen[ref.Ref] {
			return
		}
		seen[ref.Ref] = true
		refs = append(refs, ref)
	}
	for _, entry := range entries {
		if len(entry.Output) == 0 {
			continue
		}
		var value any
		if err := json.Unmarshal(entry.Output, &value); err != nil {
			continue
		}
		walkBlobRefs(value, add)
	}
	return refs
}

func walkBlobRefs(value any, visit func(extension.BlobRef)) {
	switch typed := value.(type) {
	case map[string]any:
		if ref, ok := extension.IsBlobRef(typed); ok {
			visit(ref)
			return
		}
		for _, child := range typed {
			walkBlobRefs(child, visit)
		}
	case []any:
		for _, child := range typed {
			walkBlobRefs(child, visit)
		}
	}
}

// DeleteBlobsForEntries removes the payloads referenced by entries that a
// retention sweep is about to discard. Missing stores are a no-op: hosts may
// run dry pipelines without offloading.
func DeleteBlobsForEntries(ctx context.Context, store extension.BlobStore, entries []actionlog.Entry) error {
	if store == nil {
		return nil
	}
	for _, ref := range BlobRefsInEntries(entries) {
		if err := store.Delete(ctx, ref.Ref); err != nil {
			return err
		}
	}
	return nil
}
