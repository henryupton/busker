package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterSender("http", sender{client}) }

// client doesn't follow redirects, because the secret would go with them.
var client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type sender struct{ client *http.Client }

const maxAnswer = 200 // bytes of the answer to keep in an error

func (s sender) Send(ctx context.Context, to busker.Endpoint, secret string, m busker.Message) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, to.Address, bytes.NewReader(m.Body))
	if err != nil {
		return errors.New("the url isn't valid")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "busker")
	if to.AuthHeader != "" {
		req.Header.Set(to.AuthHeader, secret)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		var wrapped *url.Error
		if errors.As(err, &wrapped) {
			err = wrapped.Err // without the URL, which could have a key in it
		}
		if ctx.Err() != nil {
			return errors.New("the destination took too long to answer")
		}
		return err
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10)) // read enough to reuse the connection
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	text := strings.ToValidUTF8(string(answer[:min(len(answer), maxAnswer)]), "")
	err = fmt.Errorf("the destination answered %s: %s", resp.Status, text)
	if to.AuthHeader != "" && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		err = fmt.Errorf("%w: %w", busker.ErrRefusedSecret, err)
	}
	return err
}
