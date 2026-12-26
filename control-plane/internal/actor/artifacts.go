package actor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
)

var (
	// ErrArtifactContentNotFound means the Actor answered, but does not know
	// the submission or the runtime artifact id.
	ErrArtifactContentNotFound = errors.New("actor does not know this artifact")

	// ErrArtifactContentUnavailable means the content endpoint failed at the
	// transport, readiness, or protocol level.
	ErrArtifactContentUnavailable = errors.New("artifact content is unavailable")
)

var runtimeArtifactIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ArtifactContentRuntime is the optional runtime capability behind
// GET /submissions/:id/artifacts/:artifactId/content. It is separate from
// Runtime so existing fakes and callers are unaffected.
type ArtifactContentRuntime interface {
	ArtifactContent(context.Context, int64, string) (ArtifactContent, error)
}

// ArtifactContent is one streaming runtime artifact. Size is the declared
// Content-Length, or -1 when the Actor omitted it. Body must be closed by the
// caller.
type ArtifactContent struct {
	MediaType string
	Size      int64
	Digest    string
	Body      io.ReadCloser
}

// ArtifactContent streams one published artifact through the existing router
// mTLS tunnel. It deliberately uses the streaming client: artifact bytes may
// be much larger than the JSON response limit, and the caller's context
// bounds the transfer. Runtime 404 maps to ErrArtifactContentNotFound; every
// other non-2xx, transport, or protocol failure maps to
// ErrArtifactContentUnavailable.
func (c *Client) ArtifactContent(ctx context.Context, submissionID int64, artifactID string) (ArtifactContent, error) {
	if !runtimeArtifactIDPattern.MatchString(artifactID) {
		return ArtifactContent{}, fmt.Errorf("%w: invalid artifact id", ErrArtifactContentUnavailable)
	}
	endpoint := c.baseURL + "/submissions/" + strconv.FormatInt(submissionID, 10) +
		"/artifacts/" + artifactID + "/content"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ArtifactContent{}, fmt.Errorf("%w: %v", ErrArtifactContentUnavailable, err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.stream.Do(request)
	if err != nil {
		return ArtifactContent{}, fmt.Errorf("%w: %v", ErrArtifactContentUnavailable, err)
	}
	if response.StatusCode == http.StatusNotFound {
		drainBody(response.Body)
		_ = response.Body.Close()
		return ArtifactContent{}, fmt.Errorf("%w: %d", ErrArtifactContentNotFound, response.StatusCode)
	}
	if response.StatusCode/100 != 2 {
		drainBody(response.Body)
		_ = response.Body.Close()
		return ArtifactContent{}, fmt.Errorf("%w: actor artifact content returned %d",
			ErrArtifactContentUnavailable, response.StatusCode)
	}
	size := int64(-1)
	if raw := response.Header.Get("Content-Length"); raw != "" {
		value, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil || value < 0 {
			_ = response.Body.Close()
			return ArtifactContent{}, fmt.Errorf("%w: invalid content length", ErrArtifactContentUnavailable)
		}
		size = value
	}
	return ArtifactContent{
		MediaType: response.Header.Get("Content-Type"),
		Size:      size,
		Digest:    response.Header.Get("Digest"),
		Body:      response.Body,
	}, nil
}

var _ ArtifactContentRuntime = (*Client)(nil)
