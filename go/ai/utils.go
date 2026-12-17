package ai

import (
	"fmt"
	"strings"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

// AutoModelProvider is the virtual provider for session-launch auto model routing:
// "providers/auto/models/{policy}" routes using the named policy in ModelRoutingConfiguration.policies.
const AutoModelProvider = "auto"

// AutoModel returns the virtual auto model resource name for policy ("providers/auto/models/{policy}").
func AutoModel(policy string) string {
	return (&aipb.ProviderRn{Provider: AutoModelProvider}).ModelRn(policy).String()
}

// AutoModelPolicy parses a virtual auto model resource name ("providers/auto/models/{policy}") and
// returns its policy id and true, or ("", false) for any concrete model.
func AutoModelPolicy(model string) (string, bool) {
	modelRn, err := aipb.ParseModelRn(model)
	if err != nil || modelRn.Provider != AutoModelProvider || modelRn.Model == "" {
		return "", false
	}
	return modelRn.Model, true
}

// IsAutoModel reports whether model is a virtual auto routing model ("providers/auto/models/{policy}").
func IsAutoModel(model string) bool {
	_, ok := AutoModelPolicy(model)
	return ok
}

// ExtractJSONString finds and extracts the first JSON object from LLM output
func ExtractJSONString(content string) (string, error) {
	// Find the first '{' and last '}'
	start := strings.Index(content, "{")
	if start == -1 {
		return "", fmt.Errorf("no JSON object found in content")
	}

	end := strings.LastIndex(content, "}")
	if end == -1 || end < start {
		return "", fmt.Errorf("no valid JSON object found in content")
	}

	return content[start : end+1], nil
}

// TruncateRunes returns text cut to its first maxLength runes.
func TruncateRunes(text string, maxLength int) string {
	if runes := []rune(text); len(runes) > maxLength {
		return string(runes[:maxLength])
	}
	return text
}
