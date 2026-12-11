package canonicalize

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmailAddress(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want string
	}{
		{"lowercase", "user@example.com", "user@example.com"},
		{"uppercase", "USER@EXAMPLE.COM", "user@example.com"},
		{"mixed case", "User@Example.Com", "user@example.com"},
		{"gmail dots", "first.last@gmail.com", "firstlast@gmail.com"},
		{"gmail plus tag", "user+tag@gmail.com", "user@gmail.com"},
		{"gmail dots and plus", "first.last+tag@gmail.com", "firstlast@gmail.com"},
		{"googlemail alias", "user@googlemail.com", "user@gmail.com"},
		{"non-gmail dots preserved", "first.last@example.com", "first.last@example.com"},
		{"non-gmail plus preserved", "user+tag@example.com", "user+tag@example.com"},
		{"whitespace trimmed", " user@example.com ", "user@example.com"},
		{"outlook plus tag dropped", "First.Last+tag@Outlook.com", "first.last@outlook.com"},
		{"hotmail plus tag dropped", "user+a+b@hotmail.co.uk", "user@hotmail.co.uk"},
		{"live dots preserved", "first.last@live.com", "first.last@live.com"},
		{"yahoo hyphen preserved", "John-Smith@Yahoo.com", "john-smith@yahoo.com"},
		{"ymail hyphen preserved", "base-keyword@ymail.com", "base-keyword@ymail.com"},
		{"yahoo plus preserved", "user+tag@yahoo.co.uk", "user+tag@yahoo.co.uk"},
		{"icloud plus tag dropped", "user+tag@me.com", "user@icloud.com"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := EmailAddress(tt.addr)
			require.Equal(t, tt.want, got)
		})
	}
}

// Every domain the replaced rules cover follows them.
func TestEmailAddressReplacedRules(t *testing.T) {
	for _, domain := range microsoftDomains {
		require.Equal(t, "a.b@"+domain, EmailAddress("A.b+tag@"+domain))
	}
	for _, domain := range yahooDomains {
		require.Equal(t, "a-b@"+domain, EmailAddress("A-b@"+domain))
	}
}
