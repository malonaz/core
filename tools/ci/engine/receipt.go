package engine

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/malonaz/core/tools/ci/github"
)

// Receipt records a passing local suite run so `tools/ci report` can attest it after `git push`.
type Receipt struct {
	Suite       string             `json:"suite"`
	Owner       string             `json:"owner"`
	Repo        string             `json:"repo"`
	HeadSHA     string             `json:"head_sha"`
	Attestation github.Attestation `json:"attestation"`
	CreatedAt   time.Time          `json:"created_at"`
}

func receiptsDir(gitDir string, treeSHA string) string {
	return filepath.Join(gitDir, "ci-receipts", treeSHA)
}

// SaveReceipt writes a Receipt to <gitDir>/ci-receipts/<treeSHA>/<suite>.json.
func SaveReceipt(gitDir string, receipt Receipt) error {
	dir := receiptsDir(gitDir, receipt.Attestation.TreeSHA)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating receipts dir: %w", err)
	}
	encoded, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling receipt: %w", err)
	}
	path := filepath.Join(dir, receipt.Suite+".json")
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		return fmt.Errorf("writing receipt: %w", err)
	}
	return nil
}

// LoadReceipts reads all Receipts saved for treeSHA.
func LoadReceipts(gitDir string, treeSHA string) ([]Receipt, error) {
	dir := receiptsDir(gitDir, treeSHA)
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading receipts dir: %w", err)
	}
	var receipts []Receipt
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("reading receipt %s: %w", entry.Name(), err)
		}
		var receipt Receipt
		if err := json.Unmarshal(data, &receipt); err != nil {
			return nil, fmt.Errorf("decoding receipt %s: %w", entry.Name(), err)
		}
		receipts = append(receipts, receipt)
	}
	return receipts, nil
}
