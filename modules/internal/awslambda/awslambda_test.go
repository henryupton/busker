package awslambda

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestServe(t *testing.T) {
	batches := []string{"fine", "fails", "crashes"}
	var answers []string
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /2018-06-01/runtime/invocation/next", func(w http.ResponseWriter, r *http.Request) {
		if len(batches) == 0 {
			cancel()
			<-r.Context().Done()
			return
		}
		w.Header().Set("Lambda-Runtime-Aws-Request-Id", batches[0])
		w.Header().Set("Lambda-Runtime-Invoked-Function-Arn", "arn:aws:lambda:ap-southeast-2:111111111111:function:worker:crm")
		w.Header().Set("Lambda-Runtime-Deadline-Ms", fmt.Sprint(time.Now().Add(time.Minute).UnixMilli()))
		io.WriteString(w, batches[0])
		batches = batches[1:]
	})
	mux.HandleFunc("POST /2018-06-01/runtime/invocation/{id}/{kind}", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		answers = append(answers, r.PathValue("id")+" "+r.PathValue("kind")+" "+string(body))
		w.WriteHeader(http.StatusAccepted)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	t.Setenv("AWS_LAMBDA_RUNTIME_API", strings.TrimPrefix(server.URL, "http://"))

	err := Serve(ctx, func(ctx context.Context, alias string, batch []byte) (any, error) {
		if alias != "crm" {
			t.Errorf("got alias %q", alias)
		}
		if end, _ := ctx.Deadline(); time.Until(end) > 56*time.Second || time.Until(end) < 50*time.Second {
			t.Errorf("%v left, want a little under a minute", time.Until(end))
		}
		switch string(batch) {
		case "fails":
			return nil, errors.New("no good")
		case "crashes":
			panic("oh no")
		}
		return map[string]int{"n": 1}, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
	want := []string{
		`fine response {"n":1}`,
		`fails error {"errorMessage":"no good","errorType":"busker"}`,
		`crashes error {"errorMessage":"busker crashed: oh no","errorType":"busker"}`,
	}
	if !reflect.DeepEqual(answers, want) {
		t.Errorf("got %q, want %q", answers, want)
	}
}

func TestServeOutsideLambda(t *testing.T) {
	t.Setenv("AWS_LAMBDA_RUNTIME_API", "")
	if err := Serve(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "AWS Lambda") {
		t.Errorf("got %v", err)
	}
}

func TestEach(t *testing.T) {
	tests := []struct {
		name   string
		groups string // one letter for each item's group
		fail   []int
		first  int   // of those left, or -1
		never  []int // items that mustn't be started
	}{
		{"all done", "abcabc", nil, -1, nil},
		{"one group stops at its failure", "aaaa", []int{1}, 1, []int{2, 3}},
		{"the first failure wins", "abab", []int{1, 2}, 1, []int{3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var done []int
			running := map[string]bool{}
			groups := strings.Split(tt.groups, "")
			got := Each(context.Background(), groups, 0, func(_ context.Context, i int) error {
				mu.Lock()
				if running[groups[i]] {
					t.Errorf("two of group %s at once", groups[i])
				}
				running[groups[i]] = true
				done = append(done, i)
				mu.Unlock()
				time.Sleep(time.Millisecond)
				mu.Lock()
				running[groups[i]] = false
				mu.Unlock()
				if slices.Contains(tt.fail, i) {
					return errors.New("no")
				}
				return nil
			})
			if tt.first < 0 && len(got) > 0 || tt.first >= 0 && (len(got) == 0 || got[0] != tt.first) {
				t.Errorf("left %v, want the first to be %d", got, tt.first)
			}
			for _, i := range tt.never {
				if slices.Contains(done, i) {
					t.Errorf("started %d after an earlier one in its group failed", i)
				}
			}
			for i := range groups {
				if finished := slices.Contains(done, i) && !slices.Contains(tt.fail, i); finished == slices.Contains(got, i) {
					t.Errorf("item %d finished: %v, and %v were left", i, finished, got)
				}
			}
		})
	}
}

func TestEachNeedsTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if got := Each(ctx, []string{"a", "b"}, 2*time.Minute, func(context.Context, int) error { t.Error("started anyway"); return nil }); !slices.Equal(got, []int{0, 1}) {
		t.Errorf("left %v", got)
	}
	if got := Each(context.Background(), nil, 0, nil); got != nil {
		t.Errorf("an empty batch left %v", got)
	}
}

func TestEachRunsTenAtOnce(t *testing.T) {
	var mu sync.Mutex
	now, most := 0, 0
	groups := make([]string, 40)
	for i := range groups {
		groups[i] = fmt.Sprint(i)
	}
	Each(context.Background(), groups, 0, func(context.Context, int) error {
		mu.Lock()
		now++
		most = max(most, now)
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		now--
		mu.Unlock()
		return nil
	})
	if most != atOnce {
		t.Errorf("%d at once, want %d", most, atOnce)
	}
}
