package auth

import (
	"net/http"
	"strings"
)

// isOrganizationRefusalError reports whether the upstream refused the account's
// whole organization (Anthropic: OAuth is not allowed for it). The answer is the
// same for every request, so it tells nothing about the request or the pool.
func isOrganizationRefusalError(err error) bool {
	if statusCodeFromError(err) != http.StatusForbidden {
		return false
	}
	body := strings.ToLower(extractErrorBody(err))
	return strings.Contains(body, "oauth_not_allowed_for_organization") ||
		strings.Contains(body, "oauth authentication is currently not allowed for this organization")
}

// releaseRefusedCredential gives the slot of an organization-refused credential
// back to max-retry-credentials. The caller's tried set still excludes the
// credential from later picks, so the loop stays bounded by the pool size.
func releaseRefusedCredential(attempted map[string]struct{}, authID string, err error) {
	if isOrganizationRefusalError(err) {
		delete(attempted, authID)
	}
}

// moreTelling returns the error to report after current followed previous. An
// organization refusal never hides an earlier failure such as an exhausted
// quota, which explains why the pool could not serve the request.
func moreTelling(previous, current error) error {
	if previous != nil && isOrganizationRefusalError(current) {
		return previous
	}
	return current
}
