package privacy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	maxPageBytes       = 2 * 1024 * 1024
	stateCompleted     = "completed"
	stateFailed        = "failed"
	statePolicyPending = "policy_pending"
)

type Client struct {
	base  string
	token string
	http  *http.Client
}

func NewClient(address, token string, allowHTTP bool) (*Client, error) {
	base, err := url.Parse(address)
	if err != nil || base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
		(base.Path != "" && base.Path != "/") || (base.Scheme != "https" && (!allowHTTP || base.Scheme != "http")) {
		return nil, fmt.Errorf("invalid Users deletion ledger URL")
	}
	if len(token) < 32 || len(token) > 4096 || strings.ContainsFunc(token, func(char rune) bool { return char < 33 || char > 126 }) {
		return nil, fmt.Errorf("invalid Users privacy service token")
	}

	return &Client{
		base:  strings.TrimSuffix(address, "/"),
		token: token,
		http: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *Client) Fetch(ctx context.Context, after, watermark int64) (Page, error) {
	if after < 0 || watermark < 0 || (watermark > 0 && after > watermark) {
		return Page{}, ErrUnavailable
	}
	query := url.Values{"after": {strconv.FormatInt(after, 10)}, "watermark": {strconv.FormatInt(watermark, 10)}, "limit": {"100"}}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/internal/privacy/deletions?"+query.Encode(), nil)
	if err != nil {
		return Page{}, ErrUnavailable
	}
	request.Header.Set("X-Privacy-Service-Token", c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return Page{}, ErrUnavailable
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK || response.ContentLength > maxPageBytes {
		return Page{}, ErrUnavailable
	}
	input := io.LimitReader(response.Body, maxPageBytes+1)
	raw, err := io.ReadAll(input)
	if err != nil || len(raw) > maxPageBytes {
		return Page{}, ErrUnavailable
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var page Page
	if err := decoder.Decode(&page); err != nil || !page.Valid(after, watermark) {
		return Page{}, ErrUnavailable
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Page{}, ErrUnavailable
	}

	return page, nil
}

func (c *Client) Acknowledge(ctx context.Context, requestID, state string) error {
	id, err := uuid.Parse(requestID)
	if err != nil || id == uuid.Nil || id.String() != requestID || (state != stateCompleted && state != statePolicyPending) {
		return ErrUnavailable
	}
	body := struct {
		State     string `json:"state"`
		ErrorCode string `json:"error_code,omitempty"`
	}{
		State: state,
	}
	if state == statePolicyPending {
		body.State, body.ErrorCode = stateFailed, statePolicyPending
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return ErrUnavailable
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/internal/privacy/deletions/"+id.String()+"/ack", bytes.NewReader(encoded))
	if err != nil {
		return ErrUnavailable
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Privacy-Service-Token", c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return ErrUnavailable
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusNoContent {
		return ErrUnavailable
	}

	return nil
}
