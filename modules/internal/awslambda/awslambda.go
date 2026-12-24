// Package awslambda runs busker worker on AWS Lambda.
package awslambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// spare is kept back from each run's time limit, to answer before Lambda stops the worker.
const spare = 5 * time.Second

// Handler deals with one batch. alias is the function alias that was called, or "".
type Handler func(ctx context.Context, alias string, batch []byte) (any, error)

// Serve calls handle with each batch Lambda has, until ctx is done. If handle returns an
// error, Lambda sends the whole batch again.
//
// https://docs.aws.amazon.com/lambda/latest/dg/runtimes-api.html
func Serve(ctx context.Context, handle Handler) error {
	host := os.Getenv("AWS_LAMBDA_RUNTIME_API")
	if host == "" {
		return errors.New("on this bus, busker worker only runs in AWS Lambda")
	}
	base := "http://" + host + "/2018-06-01/runtime/invocation/"
	for ctx.Err() == nil {
		if err := next(ctx, base, handle); err != nil {
			return err // so Lambda starts a new worker
		}
	}
	return ctx.Err()
}

func next(ctx context.Context, base string, handle Handler) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"next", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	batch, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("lambda answered %s: %s", resp.Status, batch)
	}
	limit, err := strconv.ParseInt(resp.Header.Get("Lambda-Runtime-Deadline-Ms"), 10, 64)
	if err != nil {
		return fmt.Errorf("read the time limit: %w", err)
	}
	run, cancel := context.WithDeadline(ctx, time.UnixMilli(limit).Add(-spare))
	defer cancel()

	path, answer := "/response", any(nil)
	if answer, err = safely(run, aliasIn(resp.Header.Get("Lambda-Runtime-Invoked-Function-Arn")), batch, handle); err != nil {
		slog.Error("batch failed, so Lambda will send it again", "error", err.Error())
		path, answer = "/error", map[string]string{"errorMessage": err.Error(), "errorType": "busker"}
	}
	raw, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	done, err := http.Post(base+resp.Header.Get("Lambda-Runtime-Aws-Request-Id")+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer done.Body.Close()
	if done.StatusCode != http.StatusAccepted {
		return fmt.Errorf("lambda wouldn't take the answer: %s", done.Status)
	}
	return nil
}

// aliasIn reads the end of arn:aws:lambda:<region>:<account>:function:<name>:<alias>.
func aliasIn(functionARN string) string {
	if parts := strings.Split(functionARN, ":"); len(parts) == 8 {
		return parts[7]
	}
	return ""
}

func safely(ctx context.Context, alias string, batch []byte, handle Handler) (answer any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("busker crashed: %v", p)
		}
	}()
	return handle(ctx, alias, batch)
}

const atOnce = 10

// Each calls do for every item in a batch, and returns the positions of those that weren't
// done. Items in the same group go one at a time and in order, and up to ten groups go at
// once. An item isn't started unless ctx has at least need left, or if one before it in the
// batch wasn't done.
func Each(ctx context.Context, groups []string, need time.Duration, do func(ctx context.Context, i int) error) []int {
	var order []string
	items := map[string][]int{}
	for i, g := range groups {
		if items[g] == nil {
			order = append(order, g)
		}
		items[g] = append(items[g], i)
	}
	var mu sync.Mutex
	done, first := make([]bool, len(groups)), len(groups)
	past := func(i int) bool {
		mu.Lock()
		defer mu.Unlock()
		return i > first
	}
	slots := make(chan struct{}, atOnce)
	var wg sync.WaitGroup
	for _, g := range order {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			for _, i := range items[g] {
				if past(i) {
					return
				}
				end, limited := ctx.Deadline()
				ok := (!limited || time.Until(end) >= need) && do(ctx, i) == nil
				mu.Lock()
				if done[i] = ok; !ok {
					first = min(first, i)
				}
				mu.Unlock()
				if !ok {
					return
				}
			}
		})
	}
	wg.Wait()
	var left []int
	for i, ok := range done {
		if !ok {
			left = append(left, i)
		}
	}
	return left
}
