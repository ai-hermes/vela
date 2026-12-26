package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
)

const (
	toolCursorLive     = "live"
	toolCursorSnapshot = "snapshot"
)

var errInvalidToolCursor = errors.New("invalid cursor")

// toolCursor is the opaque client cursor for GET /v1/requests/:id/tools.
// Live cursors wrap the runtime cursor; snapshot cursors pin the snapshot
// generation and the next ordinal. A cursor from another source or an older
// generation is rejected so pagination never mixes two histories.
type toolCursor struct {
	Source     string `json:"source"`
	Generation int64  `json:"generation,omitempty"`
	Next       int    `json:"next,omitempty"`
	Runtime    string `json:"runtime,omitempty"`
}

func encodeToolCursor(cursor toolCursor) (string, error) {
	raw, err := json.Marshal(cursor)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeToolCursor(raw string) (toolCursor, error) {
	if raw == "" {
		return toolCursor{}, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return toolCursor{}, errInvalidToolCursor
	}
	var cursor toolCursor
	if err := json.Unmarshal(decoded, &cursor); err != nil {
		return toolCursor{}, errInvalidToolCursor
	}
	switch cursor.Source {
	case toolCursorLive:
		if cursor.Runtime == "" || cursor.Generation != 0 || cursor.Next != 0 {
			return toolCursor{}, errInvalidToolCursor
		}
	case toolCursorSnapshot:
		if cursor.Generation <= 0 || cursor.Next < 0 || cursor.Runtime != "" {
			return toolCursor{}, errInvalidToolCursor
		}
	default:
		return toolCursor{}, errInvalidToolCursor
	}
	return cursor, nil
}
