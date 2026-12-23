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
	"sync"
	"time"
)

// spare is kept back from each run's time limit, to answer before Lambda stops the worker.
const spare = 5 * time.Second

// Serve calls handle with each batch Lambda has, until ctx is done. If handle returns an
// error, Lambda sends the whole batch again.
//
// https://docs.aws.amazon.com/lambda/latest/dg/runtimes-api.html
func Serve(ctx context.Context, handle func(ctx context.Context, batch []byte) (any, error)) error {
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

func next(ctx context.Context, base string, handle func(context.Context, []byte) (any, error)) error {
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
	if answer, err = safely(run, batch, handle); err != nil {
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

func safely(ctx context.Context, batch []byte, handle func(context.Context, []byte) (any, error)) (answer any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("busker crashed: %v", p)
		}
	}()
	return handle(ctx, batch)
}

const atOnce = 10

// Each calls do for every item in a batch, and returns the position of the first one that
// wasn't done, or -1. Items in the same group go one at a time and in order, and up to ten
// groups go at once. An item isn't started unless ctx has at least need left.
//
// Lambda sends everything from the returned position again, so nothing past it is started.
func Each(ctx context.Context, groups []string, need time.Duration, do func(ctx context.Context, i int) error) int {
	var order []string
	items := map[string][]int{}
	for i, g := range groups {
		if items[g] == nil {
			order = append(order, g)
		}
		items[g] = append(items[g], i)
	}
	var mu sync.Mutex
	first := len(groups)
	stop := func(i int) {
		mu.Lock()
		defer mu.Unlock()
		first = min(first, i)
	}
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
				if end, ok := ctx.Deadline(); ok && time.Until(end) < need || do(ctx, i) != nil {
					stop(i)
					return
				}
			}
		})
	}
	wg.Wait()
	if first == len(groups) {
		return -1
	}
	return first
}
