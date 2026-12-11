package canonicalize

import (
	"strings"

	normalizer "github.com/dimuska139/go-email-normalizer/v5"
)

var emailAddressNormalizer = newEmailAddressNormalizer()

func EmailAddress(address string) string {
	return strings.ToLower(emailAddressNormalizer.Normalize(address))
}

// newEmailAddressNormalizer replaces the library's Microsoft and Yahoo rules, which name other mailboxes: Outlook
// delivers a+b to a (the library keeps the tag as ab), and a Yahoo address with a hyphen is its own mailbox (the
// library cuts it to another account's name).
func newEmailAddressNormalizer() *normalizer.Normalizer {
	emailNormalizer := normalizer.NewNormalizer()
	for _, domain := range microsoftDomains {
		emailNormalizer.AddRule(domain, subaddressRule{})
	}
	for _, domain := range yahooDomains {
		emailNormalizer.AddRule(domain, caseRule{})
	}
	return emailNormalizer
}

// subaddressRule drops a "+" tag (RFC 5233).
type subaddressRule struct{}

func (subaddressRule) ProcessUsername(username string) string {
	username, _, _ = strings.Cut(strings.ToLower(username), "+")
	return username
}

func (subaddressRule) ProcessDomain(domain string) string { return domain }

// caseRule only folds case.
type caseRule struct{}

func (caseRule) ProcessUsername(username string) string { return strings.ToLower(username) }

func (caseRule) ProcessDomain(domain string) string { return domain }

// The library's own domain lists for the rules replaced (go-email-normalizer v5.0.0, domains.go).
var microsoftDomains = []string{
	"hotmail.com",
	"hotmail.at",
	"hotmail.be",
	"hotmail.ca",
	"hotmail.cl",
	"hotmail.co.il",
	"hotmail.co.nz",
	"hotmail.co.th",
	"hotmail.co.uk",
	"hotmail.com.ar",
	"hotmail.com.au",
	"hotmail.com.br",
	"hotmail.com.gr",
	"hotmail.com.mx",
	"hotmail.com.pe",
	"hotmail.com.tr",
	"hotmail.com.vn",
	"hotmail.cz",
	"hotmail.de",
	"hotmail.dk",
	"hotmail.es",
	"hotmail.fr",
	"hotmail.hu",
	"hotmail.id",
	"hotmail.ie",
	"hotmail.in",
	"hotmail.it",
	"hotmail.jp",
	"hotmail.kr",
	"hotmail.lv",
	"hotmail.my",
	"hotmail.ph",
	"hotmail.pt",
	"hotmail.sa",
	"hotmail.sg",
	"hotmail.sk",
	"live.com",
	"live.be",
	"live.co.uk",
	"live.com.ar",
	"live.com.mx",
	"live.de",
	"live.es",
	"live.eu",
	"live.fr",
	"live.it",
	"live.nl",
	"msn.com",
	"outlook.com",
	"outlook.at",
	"outlook.be",
	"outlook.cl",
	"outlook.co.il",
	"outlook.co.nz",
	"outlook.co.th",
	"outlook.com.ar",
	"outlook.com.au",
	"outlook.com.br",
	"outlook.com.gr",
	"outlook.com.pe",
	"outlook.com.tr",
	"outlook.com.vn",
	"outlook.cz",
	"outlook.de",
	"outlook.dk",
	"outlook.es",
	"outlook.fr",
	"outlook.hu",
	"outlook.id",
	"outlook.ie",
	"outlook.in",
	"outlook.it",
	"outlook.jp",
	"outlook.kr",
	"outlook.lv",
	"outlook.my",
	"outlook.ph",
	"outlook.pt",
	"outlook.sa",
	"outlook.sg",
	"outlook.sk",
	"passport.com",
}

var yahooDomains = []string{
	"yahoo.com.ar",
	"yahoo.com.au",
	"yahoo.at",
	"yahoo.be",
	"yahoo.com.br",
	"ca.yahoo.com",
	"qc.yahoo.com",
	"yahoo.com.co",
	"yahoo.com.hr",
	"yahoo.cz",
	"yahoo.dk",
	"yahoo.fi",
	"yahoo.fr",
	"yahoo.de",
	"yahoo.gr",
	"yahoo.com.hk",
	"yahoo.hu",
	"yahoo.co.in",
	"yahoo.in",
	"yahoo.co.id",
	"yahoo.ie",
	"yahoo.co.il",
	"yahoo.it",
	"yahoo.co.jp",
	"yahoo.com.my",
	"yahoo.com.mx",
	"yahoo.ae",
	"yahoo.nl",
	"yahoo.co.nz",
	"yahoo.no",
	"yahoo.com.ph",
	"yahoo.pl",
	"yahoo.pt",
	"yahoo.ro",
	"yahoo.ru",
	"yahoo.com.sg",
	"yahoo.co.za",
	"yahoo.es",
	"yahoo.se",
	"yahoo.ch/fr",
	"yahoo.ch/de",
	"yahoo.com.tw",
	"yahoo.co.th",
	"yahoo.com.tr",
	"yahoo.co.uk",
	"yahoo.com",
	"yahoo.com.vn",
	"ymail.com",
	"yahoodns.net",
}
