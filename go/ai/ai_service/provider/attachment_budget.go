package provider

import (
	"fmt"
)

// AttachmentBudget bounds the attachment bytes one request inlines. Spent newest message first, the first
// attachment that does not fit exhausts it: every older one is dropped, without being downloaded.
type AttachmentBudget struct {
	maxBytes   int
	spentBytes int
	exhausted  bool
}

// NewAttachmentBudget returns a budget of maxBytes.
func NewAttachmentBudget(maxBytes int) *AttachmentBudget {
	return &AttachmentBudget{maxBytes: maxBytes}
}

// Exhausted reports whether an attachment did not fit, so that no older one may be sent.
func (b *AttachmentBudget) Exhausted() bool {
	return b.exhausted
}

// Spend spends size bytes and reports whether they fit. An attachment that does not fit exhausts the budget.
func (b *AttachmentBudget) Spend(size int) bool {
	if b.exhausted || b.spentBytes+size > b.maxBytes {
		b.exhausted = true
		return false
	}
	b.spentBytes += size
	return true
}

// CheckNewestMessage fails if the newest message's attachments exhausted the budget: that message cannot be dropped.
func (b *AttachmentBudget) CheckNewestMessage() error {
	if b.exhausted {
		return fmt.Errorf("this message's attachments exceed the %d MiB a message may carry; send fewer or smaller files", b.maxBytes>>20)
	}
	return nil
}

// OmittedAttachmentText stands in for an attachment of the given kind dropped over the request's budget.
func OmittedAttachmentText(kind string) string {
	return fmt.Sprintf("[%s omitted: over the request's attachment budget]", kind)
}
