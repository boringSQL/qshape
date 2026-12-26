package qshape

import (
	"sync"
	"testing"
)

func TestParseInvalid(t *testing.T) {
	parsed, err := Parse("SELECT FROM WHERE")
	if err == nil {
		t.Fatal("expected error on invalid SQL")
	}
	if parsed != nil {
		t.Fatalf("expected nil handle, got %#v", parsed)
	}
}

func TestParsedQueryConcurrentNormalize(t *testing.T) {
	const sql = "SELECT u.id, u.name FROM users u WHERE u.id = $1"
	const want = "SELECT users.id, users.name FROM users WHERE users.id = $1"

	parsed, err := Parse(sql)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan string, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				got, err := parsed.Normalize()
				if err != nil {
					errs <- err.Error()
					return
				}
				if got != want {
					errs <- got
					return
				}
				if parsed.SQL() != sql {
					errs <- parsed.SQL()
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected concurrent result: %q", err)
	}
}
